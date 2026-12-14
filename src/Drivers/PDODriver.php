<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

use InvalidArgumentException;
use Naf\Queue\Dependency\CircuitBreaker;
use Naf\Queue\Dependency\DependencyConfigurationException;
use Naf\Queue\Dependency\DependencyUnavailableException;
use Naf\Queue\Dependency\PdoCircuitStorage;
use Naf\Queue\Dependency\ServiceDependency;
use PDO;
use RuntimeException;
use Throwable;

use function Naf\config;

/** One default channel. Enqueue uses the caller's PDO transaction; workers use a separate connection. */
final class PDODriver implements LeaseQueueDriverInterface, QueueDeadletterDriverInterface, DelayedQueueDriverInterface
{
    private readonly CircuitBreaker $breaker;
    private readonly bool $probeOnReserve;
    private ?bool $hasHistory = null;
    private readonly ?string $deadletterTable;

    public function __construct(
        private PDO $pdo,
        private int $leaseSeconds = 300,
        ?string $deadletters = null,
        ?array $services = null,
        ?bool $probeOnReserve = null,
    ) {
        if ($leaseSeconds < 1) {
            throw new InvalidArgumentException('Lease must be positive.');
        }
        if (
            !in_array($pdo->getAttribute(PDO::ATTR_DRIVER_NAME), ['mysql', 'pgsql', 'sqlite'], true)
        ) {
            throw new InvalidArgumentException('Unsupported PDO queue driver.');
        }

        // A standalone migration can supply the same table without booting a host application.
        $deadletters ??= defined('BASE_PATH') ? config('queue:deadletters') : null;
        $services ??= defined('BASE_PATH') ? config('queue:services', []) : [];
        $this->breaker         = new CircuitBreaker(new PdoCircuitStorage($pdo), $services);
        $this->probeOnReserve  = $probeOnReserve ?? (defined('BASE_PATH') ? config('queue:probe_on_reserve', true) : true);
        $this->deadletterTable = $deadletters === null ? null : $this->quoteDeadletterTable($deadletters);
    }

    private function quoteDeadletterTable(mixed $table): string
    {
        // PDO cannot bind identifiers. Keep names portable and distinct from live jobs and history.
        if (!is_string($table) || !preg_match('/^[a-zA-Z_][a-zA-Z0-9_]{0,62}\z/', $table)
            || in_array(strtolower($table), ['naf_queue_jobs', 'naf_queue_job_attempts', 'naf_queue_services'], true)) {
            throw new InvalidArgumentException('queue:deadletters must name a dedicated PDO table.');
        }

        return $this->driver() === 'mysql' ? "`$table`" : '"' . $table . '"';
    }

    /** Explicit installation outside request/transaction paths, suitable for a host migration. */
    public function install(): void
    {
        if ($this->pdo->inTransaction() && $this->driver() === 'mysql') {
            throw new RuntimeException('MySQL queue DDL cannot run inside a transaction.');
        }
        $id = match ($this->driver()) {
            'mysql' => 'BIGINT AUTO_INCREMENT PRIMARY KEY',
            'pgsql' => 'BIGSERIAL PRIMARY KEY',
            default => 'INTEGER PRIMARY KEY AUTOINCREMENT',
        };
        $this->pdo->exec(
            "CREATE TABLE IF NOT EXISTS naf_queue_jobs (id $id, job_class VARCHAR(255) NOT NULL, payload TEXT NOT NULL, dedup_key VARCHAR(64) NULL UNIQUE, state VARCHAR(16) NOT NULL DEFAULT 'ready', attempts INTEGER NOT NULL DEFAULT 0, available_at BIGINT NOT NULL, lease_until BIGINT NULL, lease_token VARCHAR(64) NULL, last_error TEXT NULL, created_at BIGINT NOT NULL)",
        );
        // A separate history survives acknowledgement and manual requeue of the live job.
        $this->pdo->exec(
            "CREATE TABLE IF NOT EXISTS naf_queue_job_attempts (
                id $id,
                job_id BIGINT NOT NULL,
                job_class VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                created_at BIGINT NOT NULL,
                attempt INTEGER NOT NULL,
                started_at BIGINT NULL,
                recorded_at BIGINT NOT NULL,
                outcome VARCHAR(16) NOT NULL,
                error TEXT NULL,
                retry_job_id BIGINT NULL
            )",
        );
        (new PdoCircuitStorage($this->pdo))->install();
        $this->hasHistory = null;
        $this->installIndex('naf_queue_due', 'naf_queue_jobs', 'state, available_at, lease_until');
        $this->installIndex('naf_queue_history', 'naf_queue_job_attempts', 'job_id, id');
        $this->installIndex('naf_queue_retries', 'naf_queue_job_attempts', 'retry_job_id');

        if ($this->deadletterTable !== null) {
            $historyType = $this->driver() === 'mysql' ? 'LONGTEXT' : 'TEXT';
            // Keep the original queue ID so history and targeted retries survive a storage change.
            $this->pdo->exec(
                "CREATE TABLE IF NOT EXISTS {$this->deadletterTable} (
                    id BIGINT PRIMARY KEY,
                    job_class VARCHAR(255) NOT NULL,
                    payload TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    last_error TEXT NULL,
                    created_at BIGINT NOT NULL,
                    failed_at BIGINT NULL,
                    errors $historyType NOT NULL
                )",
            );
            $this->transaction(function (): void {
                $failed = $this->pdo->query("SELECT id, attempts, last_error FROM naf_queue_jobs WHERE state='failed' ORDER BY id" . $this->lock());
                foreach ($failed->fetchAll(PDO::FETCH_ASSOC) as $row) {
                    $this->moveFailedJob($row['id'], $row);
                }
            });
        }
    }

    private function installIndex(string $name, string $table, string $columns): void
    {
        if ($this->driver() === 'mysql') {
            $statement = $this->pdo->prepare(
                'SELECT 1 FROM information_schema.statistics
                 WHERE table_schema=DATABASE() AND table_name=? AND index_name=? LIMIT 1',
            );
            $statement->execute([$table, $name]);
            if (!$statement->fetchColumn()) {
                $this->pdo->exec("CREATE INDEX $name ON $table ($columns)");
            }

            return;
        }

        $this->pdo->exec("CREATE INDEX IF NOT EXISTS $name ON $table ($columns)");
    }

    public function enqueue(string $class, array $payload): void
    {
        $this->enqueueAt($class, $payload, time());
    }

    public function enqueueAt(string $class, array $payload, int $availableAt): void
    {
        if ($availableAt < 0) {
            throw new InvalidArgumentException('Availability must be a non-negative Unix timestamp.');
        }
        if ($class === '' || strlen($class) > 255) {
            throw new InvalidArgumentException('Invalid job class.');
        }
        $key = $this->dedupKey($class, $payload);
        $sql = 'INSERT INTO naf_queue_jobs(job_class,payload,dedup_key,available_at,created_at) VALUES(?,?,?,?,?)';
        $sql
            .= $this->driver() === 'mysql'
                ? ' ON DUPLICATE KEY UPDATE id=id'
                : ' ON CONFLICT(dedup_key) DO NOTHING';
        $this->pdo
            ->prepare($sql)
            ->execute([$class, json_encode($payload, JSON_THROW_ON_ERROR), $key, $availableAt, time()]);
    }

    public function dequeue(): ?array
    {
        return $this->reserve();
    }

    public function registerService(ServiceDependency $service): void
    {
        $this->breaker->register($service);
    }

    public function checkServices(): void
    {
        if ($this->pdo->inTransaction()) {
            throw new RuntimeException('Check services outside application transactions.');
        }
        $this->breaker->tick();
    }

    public function serviceStatus(): array
    {
        $result = $this->breaker->status();
        if ($result === []) {
            return [];
        }
        $jobs = $this->pdo->prepare("SELECT job_class, COUNT(*) AS total FROM naf_queue_jobs
            WHERE (state='ready' AND available_at<=?) OR (state='reserved' AND lease_until<=?) GROUP BY job_class");
        $jobs->execute([time(), time()]);
        foreach ($jobs->fetchAll(PDO::FETCH_ASSOC) as $row) {
            foreach ($this->breaker->requirements($row['job_class']) as $name) {
                if ($result[$name]['state'] !== 'CLOSED') {
                    $result[$name]['blocked_jobs'] += (int) $row['total'];
                }
            }
        }

        return $result;
    }

    /** The service row is locked until the claim commits. Expired job leases free capacity automatically. */
    private function activeJobs(string $service): int
    {
        $statement = $this->pdo->prepare("SELECT job_class, COUNT(*) AS total FROM naf_queue_jobs
            WHERE state='reserved' AND lease_until>? GROUP BY job_class");
        $statement->execute([time()]);
        $count = 0;
        foreach ($statement->fetchAll(PDO::FETCH_ASSOC) as $row) {
            if (in_array($service, $this->breaker->requirements($row['job_class']), true)) {
                $count += (int) $row['total'];
            }
        }

        return $count;
    }

    /** Skip whole blocked classes. Never claim, increment or reorder a waiting job. */
    private function nextJob(int $now): ?array
    {
        $skip               = [];
        $configurationError = null;
        while (true) {
            $filter = $skip === [] ? '' : ' AND job_class NOT IN (' . implode(',', array_fill(0, count($skip), '?')) . ')';
            $query  = $this->pdo->prepare(
                "SELECT * FROM naf_queue_jobs WHERE ((state='ready' AND available_at<=?) OR (state='reserved' AND lease_until<=?))"
                    . $filter . ' ORDER BY id LIMIT 1' . $this->lock(),
            );
            $query->execute([$now, $now, ...$skip]);
            $row = $query->fetch(PDO::FETCH_ASSOC);
            $query->closeCursor();
            if (!$row) {
                if ($configurationError !== null) {
                    throw $configurationError;
                }

                return null;
            }

            try {
                if ($this->breaker->available($this->breaker->requirements($row['job_class']), $this->activeJobs(...))) {
                    return $row;
                }
            } catch (DependencyConfigurationException $error) {
                $configurationError = $error;
            }
            $skip[] = $row['job_class'];
            // Release this job and its service locks before scanning again. A competing
            // worker may hold the next job while waiting for the same service row.
            $this->pdo->commit();
            $this->pdo->beginTransaction();
        }
    }

    public function reserve(?int $maxAttempts = null): ?array
    {
        if ($this->pdo->inTransaction()) {
            throw new RuntimeException('Reserve jobs outside application transactions.');
        }
        if ($this->probeOnReserve) {
            $this->checkServices();
        }
        $this->pdo->beginTransaction();

        try {
            $now = time();
            $row = $this->nextJob($now);
            if (!$row) {
                $this->pdo->commit();

                return null;
            }
            if ($row['state'] === 'reserved') {
                $exhausted = $maxAttempts !== null && (int) $row['attempts'] >= max(1, $maxAttempts);
                $reason    = 'Reservation expired before acknowledgement.';
                if ($exhausted) {
                    $this->failLockedJob($row, $reason);
                }
                $this->record($row['id'], 'expired', $reason);
            }

            $payload = json_decode($row['payload'], true);
            if (!is_array($payload)) {
                $this->failLockedJob($row, 'Invalid JSON payload.');
            }

            $token = bin2hex(random_bytes(24));
            $this->pdo
                ->prepare(
                    "UPDATE naf_queue_jobs SET state='reserved',attempts=attempts+1,lease_until=?,lease_token=? WHERE id=?",
                )
                ->execute([$now + $this->leaseSeconds, $token, $row['id']]);
            $reservation = [
                'id'         => (string) $row['id'],
                'token'      => $token,
                'class'      => $row['job_class'],
                'payload'    => $payload,
                'attempts'   => (int) $row['attempts'] + 1,
                'started_at' => $now,
            ];
            if ($this->deadletterTable !== null && ($row['attempts'] > 0 || $this->isManualRetry($row['id']))) {
                $reservation['errors'] = $this->failureHistory($row['id']);
            }
            $this->pdo->commit();

            return $reservation;
        } catch (Throwable $e) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            throw $e;
        }
    }

    private function isManualRetry(int|string $id): bool
    {
        $retry = $this->pdo->prepare('SELECT 1 FROM naf_queue_job_attempts WHERE retry_job_id=? LIMIT 1');
        $retry->execute([$id]);

        return (bool) $retry->fetchColumn();
    }

    public function acknowledge(array $reservation): void
    {
        $this->transaction(function () use ($reservation): void {
            if ($this->historyAvailable()) {
                if ($reservation['attempts'] > 1 || $this->isManualRetry($reservation['id'])) {
                    $this->record($reservation['id'], 'recovered', null, $reservation['started_at'] ?? null);
                }
            }

            // A stale token rolls back the recovery event as well.
            $this->fenced(
                "DELETE FROM naf_queue_jobs WHERE id=? AND lease_token=? AND state='reserved' AND lease_until>?",
                [],
                $reservation,
            );
            $this->breaker->succeeded($this->breaker->requirements($reservation['class']));
        });
    }

    public function renew(array $reservation): void
    {
        $this->fenced(
            'UPDATE naf_queue_jobs SET lease_until=CASE WHEN lease_until>=? THEN lease_until+1 ELSE ? END WHERE id=? AND lease_token=? AND state=\'reserved\' AND lease_until>?',
            [time() + $this->leaseSeconds, time() + $this->leaseSeconds],
            $reservation,
        );
    }

    public function deferUnavailable(array $reservation, DependencyUnavailableException $error): bool
    {
        if (!in_array($error->service, $this->breaker->requirements($reservation['class']), true)) {
            return false;
        }
        // The service failed after reservation. Refund this attempt and open the circuit
        // atomically so a stale worker can neither pause the service nor lose the job.
        $this->transaction(function () use ($reservation, $error): void {
            $this->fenced(
                "UPDATE naf_queue_jobs SET state='ready', attempts=attempts-1, lease_token=NULL, lease_until=NULL
                WHERE id=? AND lease_token=? AND state='reserved' AND lease_until>?",
                [],
                $reservation,
            );
            $delay = $this->breaker->unavailable($error->service);
            if ($delay > 0) {
                $this->pdo->prepare('UPDATE naf_queue_jobs SET available_at=? WHERE id=?')
                    ->execute([time() + $delay, $reservation['id']]);
            }
        });

        return true;
    }

    public function release(
        array $reservation,
        Throwable $error,
        int $maxAttempts,
        int $retryDelay,
    ): void {
        if ($error instanceof DependencyUnavailableException && $this->deferUnavailable($reservation, $error)) {
            return;
        }

        $failed = (int) $reservation['attempts'] >= max(1, $maxAttempts);
        $reason = FailureDetails::describe($error);
        $sql    = 'UPDATE naf_queue_jobs SET state=?,available_at=?,lease_token=NULL,lease_until=NULL,last_error=?'
            . ($failed ? ',dedup_key=NULL' : '')
            . " WHERE id=? AND lease_token=? AND state='reserved' AND lease_until>?";

        $this->transaction(function () use ($sql, $failed, $retryDelay, $reason, $reservation): void {
            $this->fenced(
                $sql,
                [$failed ? 'failed' : 'ready', time() + max(0, $retryDelay), $reason],
                $reservation,
            );
            if ($failed) {
                $this->finishFailure($reservation['id'], $reason, $reservation['started_at'] ?? null);
            } else {
                $this->record($reservation['id'], 'retry', $reason, $reservation['started_at'] ?? null);
            }
        });
    }

    public function deadletter(string $class, array $payload, Throwable $exception): void
    {
        $reason = FailureDetails::describe($exception);
        $this->transaction(function () use ($class, $payload, $reason): void {
            $id = $this->insertJob($class, $payload, 'failed', $reason);
            $this->finishFailure($id, $reason);
        });
    }

    /** Retry all failed jobs, or select a single persistent queue row by ID. */
    public function retryFailed(bool $keep = false, ?int $id = null): int
    {
        if ($this->pdo->inTransaction()) {
            throw new RuntimeException('Retry failed jobs outside application transactions.');
        }

        return $this->transaction(function () use ($keep, $id): int {
            $count = 0;
            foreach ($this->failedJobs($id) as [$table, $row]) {
                $payload = json_decode($row['payload'], true);
                if (!is_array($payload)) {
                    // A malformed external payload needs repair before it can run.
                    continue;
                }
                unset($payload['_attempts']);
                $key = $this->dedupKey($row['job_class'], $payload);
                if ($key !== null) {
                    $pending = $this->pdo->prepare('SELECT id FROM naf_queue_jobs WHERE dedup_key=?');
                    $pending->execute([$key]);
                    if ($pending->fetchColumn() !== false) {
                        continue;
                    }
                }

                // A concurrent enqueue must roll back this retry, never silently consume the failure.
                $newId = $this->insertJob($row['job_class'], $payload, 'ready', null);
                $this->record($row['id'], 'requeued', $row['last_error'], null, $newId, $table);
                if (!$keep) {
                    $delete = $this->pdo->prepare("DELETE FROM $table WHERE id=?" . ($table === 'naf_queue_jobs' ? " AND state='failed'" : ''));
                    $delete->execute([$row['id']]);
                    if ($delete->rowCount() !== 1) {
                        throw new RuntimeException('Could not retire the failed job.');
                    }
                }
                ++$count;
            }

            return $count;
        });
    }

    /** Older workers may still have left inline failures during a rolling upgrade. */
    private function failedJobs(?int $id): iterable
    {
        $sources = ['naf_queue_jobs' => "state='failed'"];
        if ($this->deadletterTable !== null) {
            $sources[$this->deadletterTable] = '1=1';
        }
        foreach ($sources as $table => $condition) {
            $sql = "SELECT id, job_class, payload, last_error FROM $table WHERE $condition";
            if ($id !== null) {
                $sql .= ' AND id=?';
            }
            $statement = $this->pdo->prepare($sql . ' ORDER BY id' . $this->lock());
            $statement->execute($id === null ? [] : [$id]);
            foreach ($statement->fetchAll(PDO::FETCH_ASSOC) as $row) {
                yield [$table, $row];
            }
        }
    }

    private function dedupKey(string $class, array $payload): ?string
    {
        return isset($payload['_job_id'])
            ? hash('sha256', $class . ':' . (string) $payload['_job_id'])
            : null;
    }

    private function insertJob(string $class, array $payload, string $state, ?string $reason): string
    {
        $sql = 'INSERT INTO naf_queue_jobs(job_class,payload,dedup_key,state,available_at,created_at,last_error)
                VALUES(?,?,?,?,?,?,?)';
        $postgres  = $this->driver() === 'pgsql';
        $statement = $this->pdo->prepare($sql . ($postgres ? ' RETURNING id' : ''));
        $key       = $state === 'ready' ? $this->dedupKey($class, $payload) : null;
        $now       = time();
        if (!$statement->execute([$class, json_encode($payload, JSON_THROW_ON_ERROR), $key, $state, $now, $now, $reason])) {
            throw new RuntimeException('Could not insert queue job.');
        }

        return (string) ($postgres ? $statement->fetchColumn() : $this->pdo->lastInsertId());
    }

    private function failLockedJob(array $row, string $reason): never
    {
        $statement = $this->pdo->prepare(
            "UPDATE naf_queue_jobs SET state='failed', dedup_key=NULL, lease_until=NULL, lease_token=NULL, last_error=?
             WHERE id=?",
        );
        if (!$statement->execute([$reason, $row['id']])) {
            throw new RuntimeException('Could not mark queue job as failed.');
        }
        $this->finishFailure($row['id'], $reason);
        $this->pdo->commit();

        throw new JobDeadletteredException("Queue job {$row['id']} was marked failed. $reason");
    }

    private function finishFailure(string|int $id, string $reason, ?int $startedAt = null): void
    {
        $this->record($id, 'failed', $reason, $startedAt);
        if ($this->deadletterTable !== null) {
            $this->moveFailedJob($id);
        }
    }

    private function failureHistory(string|int $id): array
    {
        // A manual retry gets a new ID. Follow its predecessors to retain earlier failures.
        // For jobs predating attempt history, only the requeue event has the old error.
        $history = $this->pdo->prepare(
            "WITH RECURSIVE jobs(id) AS (
                SELECT id FROM naf_queue_jobs WHERE id=?
                UNION
                SELECT a.job_id FROM naf_queue_job_attempts a JOIN jobs ON a.retry_job_id=jobs.id
            )
            SELECT job_id, attempt, CASE WHEN outcome='requeued' THEN NULL ELSE recorded_at END AS recorded_at, error
            FROM naf_queue_job_attempts a WHERE job_id IN (SELECT id FROM jobs) AND (
                outcome IN ('retry','expired','failed') OR (
                    outcome='requeued' AND error IS NOT NULL AND retry_job_id IN (SELECT id FROM jobs)
                    AND NOT EXISTS (SELECT 1 FROM naf_queue_job_attempts f WHERE f.job_id=a.job_id AND f.outcome='failed')
                )
            ) ORDER BY id",
        );
        $history->execute([$id]);

        return $history->fetchAll(PDO::FETCH_ASSOC);
    }

    /** Copy diagnostics alongside the original payload, never into constructor arguments. */
    private function moveFailedJob(string|int $id, ?array $legacy = null): void
    {
        $errors = $this->failureHistory($id);
        if ($errors === [] && isset($legacy['last_error'])) {
            $errors[] = ['job_id' => $id, 'attempt' => $legacy['attempts'], 'recorded_at' => null, 'error' => $legacy['last_error']];
        }
        $failedAt = $errors === [] ? null : end($errors)['recorded_at'];

        $insert = $this->pdo->prepare(
            "INSERT INTO {$this->deadletterTable} (id,job_class,payload,attempts,last_error,created_at,failed_at,errors)
             SELECT id,job_class,payload,attempts,last_error,created_at,?,? FROM naf_queue_jobs WHERE state='failed' AND id=?",
        );
        if (!$insert->execute([$failedAt, json_encode($errors, JSON_THROW_ON_ERROR), $id]) || $insert->rowCount() !== 1) {
            throw new RuntimeException('Could not store failed queue job.');
        }

        $delete = $this->pdo->prepare("DELETE FROM naf_queue_jobs WHERE state='failed' AND id=?");
        if (!$delete->execute([$id]) || $delete->rowCount() !== 1) {
            throw new RuntimeException('Could not retire failed queue job.');
        }
    }

    private function historyAvailable(): bool
    {
        // Older installations can still drain their queues before the additive migration.
        if ($this->hasHistory === null) {
            $sql = match ($this->driver()) {
                'mysql' => "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='naf_queue_job_attempts'",
                'pgsql' => "SELECT 1 WHERE to_regclass('naf_queue_job_attempts') IS NOT NULL",
                default => "SELECT 1 FROM sqlite_master WHERE type='table' AND name='naf_queue_job_attempts'",
            };
            $this->hasHistory = (bool) $this->pdo->query($sql)->fetchColumn();
        }

        return $this->hasHistory;
    }

    private function record(
        string|int $jobId,
        string $outcome,
        ?string $error,
        ?int $startedAt = null,
        ?string $retryJobId = null,
        string $table = 'naf_queue_jobs',
    ): void {
        if (!$this->historyAvailable()) {
            return;
        }

        $statement = $this->pdo->prepare(
            "INSERT INTO naf_queue_job_attempts
                (job_id, job_class, payload, created_at, attempt, started_at, recorded_at, outcome, error, retry_job_id)
             SELECT id, job_class, payload, created_at, attempts, ?, ?, ?, ?, ? FROM $table WHERE id=?",
        );
        $statement->execute([$startedAt, time(), $outcome, $error, $retryJobId, $jobId]);
        if ($statement->rowCount() !== 1) {
            throw new RuntimeException('Could not write queue failure history.');
        }
    }

    private function transaction(callable $operation): mixed
    {
        $nested = $this->pdo->inTransaction();
        if ($nested) {
            $this->pdo->exec('SAVEPOINT naf_queue_failure');
        } else {
            $this->pdo->beginTransaction();
        }

        try {
            $result = $operation();
            if ($nested) {
                $this->pdo->exec('RELEASE SAVEPOINT naf_queue_failure');
            } else {
                $this->pdo->commit();
            }

            return $result;
        } catch (Throwable $error) {
            if ($this->pdo->inTransaction()) {
                if ($nested) {
                    $this->pdo->exec('ROLLBACK TO SAVEPOINT naf_queue_failure');
                } else {
                    $this->pdo->rollBack();
                }
            }

            throw $error;
        }
    }

    private function fenced(string $sql, array $values, array $reservation): void
    {
        $q = $this->pdo->prepare($sql);
        $q->execute([...$values, $reservation['id'], $reservation['token'], time()]);
        if ($q->rowCount() !== 1) {
            throw new RuntimeException(
                'Queue reservation lease was lost; do not acknowledge or modify another worker\'s claim.',
            );
        }
    }

    private function driver(): string
    {
        return $this->pdo->getAttribute(PDO::ATTR_DRIVER_NAME);
    }

    private function lock(): string
    {
        return $this->driver() === 'sqlite' ? '' : ' FOR UPDATE SKIP LOCKED';
    }
}
