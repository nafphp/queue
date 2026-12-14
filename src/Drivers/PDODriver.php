<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

use InvalidArgumentException;
use PDO;
use RuntimeException;
use Throwable;

/** One default channel. Enqueue uses the caller's PDO transaction; workers use a separate connection. */
final class PDODriver implements LeaseQueueDriverInterface, QueueDeadletterDriverInterface, DelayedQueueDriverInterface
{
    private ?bool $hasHistory = null;

    public function __construct(private PDO $pdo, private int $leaseSeconds = 300)
    {
        if ($leaseSeconds < 1) {
            throw new InvalidArgumentException('Lease must be positive.');
        }
        if (
            !in_array($pdo->getAttribute(PDO::ATTR_DRIVER_NAME), ['mysql', 'pgsql', 'sqlite'], true)
        ) {
            throw new InvalidArgumentException('Unsupported PDO queue driver.');
        }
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
        $this->hasHistory = null;
        $this->installIndex('naf_queue_due', 'naf_queue_jobs', 'state, available_at, lease_until');
        $this->installIndex('naf_queue_history', 'naf_queue_job_attempts', 'job_id, id');
        $this->installIndex('naf_queue_retries', 'naf_queue_job_attempts', 'retry_job_id');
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

    public function reserve(?int $maxAttempts = null): ?array
    {
        if ($this->pdo->inTransaction()) {
            throw new RuntimeException('Reserve jobs outside application transactions.');
        }
        $this->pdo->beginTransaction();

        try {
            $now = time();
            $q   = $this->pdo->prepare(
                "SELECT * FROM naf_queue_jobs WHERE (state='ready' AND available_at<=?) OR (state='reserved' AND lease_until<=?) ORDER BY id LIMIT 1"
                    . $this->lock(),
            );
            $q->execute([$now, $now]);
            $row = $q->fetch(PDO::FETCH_ASSOC);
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
            $this->pdo->commit();

            return [
                'id'         => (string) $row['id'],
                'token'      => $token,
                'class'      => $row['job_class'],
                'payload'    => $payload,
                'attempts'   => (int) $row['attempts'] + 1,
                'started_at' => $now,
            ];
        } catch (Throwable $e) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }
            throw $e;
        }
    }

    public function acknowledge(array $reservation): void
    {
        $this->transaction(function () use ($reservation): void {
            if ($this->historyAvailable()) {
                $retry = $this->pdo->prepare('SELECT 1 FROM naf_queue_job_attempts WHERE retry_job_id=? LIMIT 1');
                $retry->execute([$reservation['id']]);
                $manualRetry = (bool) $retry->fetchColumn();
                $retry->closeCursor();
                if ($reservation['attempts'] > 1 || $manualRetry) {
                    $this->record($reservation['id'], 'recovered', null, $reservation['started_at'] ?? null);
                }
            }

            // A stale token rolls back the recovery event as well.
            $this->fenced(
                "DELETE FROM naf_queue_jobs WHERE id=? AND lease_token=? AND state='reserved' AND lease_until>?",
                [],
                $reservation,
            );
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

    public function release(
        array $reservation,
        Throwable $error,
        int $maxAttempts,
        int $retryDelay,
    ): void {
        $failed = (int) $reservation['attempts'] >= max(1, $maxAttempts);
        $reason = $this->describe($error);
        $sql    = 'UPDATE naf_queue_jobs SET state=?,available_at=?,lease_token=NULL,lease_until=NULL,last_error=?'
            . ($failed ? ',dedup_key=NULL' : '')
            . " WHERE id=? AND lease_token=? AND state='reserved' AND lease_until>?";

        $this->transaction(function () use ($sql, $failed, $retryDelay, $reason, $reservation): void {
            $this->fenced(
                $sql,
                [$failed ? 'failed' : 'ready', time() + max(0, $retryDelay), $reason],
                $reservation,
            );
            $this->record($reservation['id'], $failed ? 'failed' : 'retry', $reason, $reservation['started_at'] ?? null);
        });
    }

    public function deadletter(string $class, array $payload, Throwable $exception): void
    {
        $reason = $this->describe($exception);
        $this->transaction(function () use ($class, $payload, $reason): void {
            $id = $this->insertJob($class, $payload, 'failed', $reason);
            $this->record($id, 'failed', $reason);
        });
    }

    /** Retry all failed jobs, or select a single persistent queue row by ID. */
    public function retryFailed(bool $keep = false, ?int $id = null): int
    {
        if ($this->pdo->inTransaction()) {
            throw new RuntimeException('Retry failed jobs outside application transactions.');
        }

        return $this->transaction(function () use ($keep, $id): int {
            $sql = "SELECT id, job_class, payload, last_error FROM naf_queue_jobs WHERE state='failed'";
            if ($id !== null) {
                $sql .= ' AND id=?';
            }
            $statement = $this->pdo->prepare($sql . ' ORDER BY id' . $this->lock());
            $statement->execute($id === null ? [] : [$id]);
            $rows  = $statement->fetchAll(PDO::FETCH_ASSOC);
            $count = 0;
            foreach ($rows as $row) {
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
                $this->record($row['id'], 'requeued', $row['last_error'], null, $newId);
                if (!$keep) {
                    $delete = $this->pdo->prepare("DELETE FROM naf_queue_jobs WHERE id=? AND state='failed'");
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
        $this->record($row['id'], 'failed', $reason);
        $this->pdo->commit();

        throw new JobDeadletteredException("Queue job {$row['id']} was marked failed. $reason");
    }

    private function describe(Throwable $error): string
    {
        // Exception messages and stack traces can contain connection strings and user data.
        $class  = explode("\0", $error::class, 2)[0];
        $reason = $class . ' (code ' . (int) $error->getCode() . ')';
        if ($error instanceof QueueFailureDetailsInterface) {
            try {
                $reason .= ': ' . $error->queueFailureDetails();
            } catch (Throwable) {
                // Diagnostics must not prevent release of the reservation.
                return $reason;
            }
        }

        $reason = substr($reason, 0, 4000);

        return preg_match('//u', $reason) ? str_replace("\0", '', $reason) : $class;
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
    ): void {
        if (!$this->historyAvailable()) {
            return;
        }

        $statement = $this->pdo->prepare(
            'INSERT INTO naf_queue_job_attempts
                (job_id, job_class, payload, created_at, attempt, started_at, recorded_at, outcome, error, retry_job_id)
             SELECT id, job_class, payload, created_at, attempts, ?, ?, ?, ?, ? FROM naf_queue_jobs WHERE id=?',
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
