<?php

declare(strict_types=1);

namespace Tests\Unit;

use Naf\Queue\Core\Queue;
use Naf\Queue\Drivers\PDODriver;
use Naf\Queue\Drivers\QueueFailureDetailsInterface;
use PDO;
use PDOException;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class PDODriverTest extends TestCase
{
    private PDO $pdo;
    private PDODriver $driver;

    protected function setUp(): void
    {
        $this->pdo = new PDO('sqlite::memory:', null, null, [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
        ]);
        $this->driver = new PDODriver($this->pdo, 30);
        $this->driver->install();
    }

    public function testTransactionalEnqueueAndCoalescing(): void
    {
        $this->pdo->beginTransaction();
        $this->driver->enqueue('Job', []);
        $this->pdo->rollBack();
        self::assertNull($this->driver->reserve());
        $this->driver->enqueue('Job', ['_job_id' => 'one']);
        $this->driver->enqueue('Job', ['_job_id' => 'one']);
        $job = $this->driver->reserve();
        self::assertNotNull($job);
        self::assertNull($this->driver->reserve());
        $this->driver->renew($job);
        $this->driver->acknowledge($job);
        self::assertSame(
            0,
            (int) $this->pdo->query('SELECT COUNT(*) FROM naf_queue_jobs')->fetchColumn(),
        );
    }

    public function testDelayedJobsStayDurableWithoutBlockingReadyWork(): void
    {
        $queue = new Queue($this->driver);
        $queue->pushAfter(3600, 'DelayedJob', ['_job_id' => 'delayed']);
        $queue->pushAfter(7200, 'DelayedJob', ['_job_id' => 'delayed']);
        $queue->push('ReadyJob');
        self::assertSame(2, (int) $this->pdo->query('SELECT COUNT(*) FROM naf_queue_jobs')->fetchColumn());
        $ready = $this->driver->reserve();
        self::assertSame('ReadyJob', $ready['class']);
        $this->driver->acknowledge($ready);
        self::assertNull($this->driver->reserve());
        $this->pdo->exec('UPDATE naf_queue_jobs SET available_at=0');
        $due = $this->driver->reserve();
        self::assertSame('DelayedJob', $due['class']);
        $this->driver->release($due, new RuntimeException('retry'), 3, 0);
        $retry = $this->driver->reserve();
        self::assertSame(2, $retry['attempts']);
        $this->driver->acknowledge($retry);
    }

    public function testDelayedEnqueueUsesTheCallerTransaction(): void
    {
        $this->pdo->beginTransaction();
        (new Queue($this->driver))->pushAfter(30, 'DelayedJob');
        $this->pdo->rollBack();
        self::assertSame(0, (int) $this->pdo->query('SELECT COUNT(*) FROM naf_queue_jobs')->fetchColumn());
    }

    public function testExpiredReservationIsRecoveredAndOldOwnerFenced(): void
    {
        $this->driver->enqueue('Job', []);
        $first = $this->driver->reserve();
        $this->pdo->exec('UPDATE naf_queue_jobs SET lease_until=0');
        $second = $this->driver->reserve();
        self::assertSame(2, $second['attempts']);
        self::assertNotSame($first['token'], $second['token']);

        try {
            $this->driver->acknowledge($first);
            self::fail('Old owner ack accepted');
        } catch (RuntimeException $e) {
            self::assertStringContainsString('lease was lost', $e->getMessage());
        }
        $this->driver->acknowledge($second);
        self::assertNull($this->driver->reserve());
    }

    public function testRetryDeadletterAndManualRecovery(): void
    {
        $this->driver->enqueue('Job', ['hello' => 'world']);
        $one = $this->driver->reserve();
        $this->driver->release($one, new RuntimeException('failed'), 2, 0);
        $two = $this->driver->reserve();
        self::assertSame(2, $two['attempts']);
        $this->driver->release($two, new RuntimeException('failed again'), 2, 0);
        self::assertNull($this->driver->reserve());
        self::assertSame(
            'failed',
            $this->pdo->query('SELECT state FROM naf_queue_jobs')->fetchColumn(),
        );
        self::assertSame(1, $this->driver->retryFailed());
        $retry = $this->driver->reserve();
        self::assertSame(1, $retry['attempts']);
        self::assertSame(['hello' => 'world'], $retry['payload']);
        $this->driver->acknowledge($retry);
    }

    public function testHistorySurvivesTargetedRetryAndAcknowledgement(): void
    {
        $this->driver->install();
        $this->driver->enqueue('Validate', ['_job_id' => 'one', 'attachmentId' => 17]);
        $first = $this->driver->reserve();
        $this->driver->release($first, new RuntimeException('password=secret'), 2, 0);
        $second = $this->driver->reserve();
        $this->driver->release($second, new SafeFailure('private details'), 2, 0);
        $this->driver->deadletter('Other', [], new RuntimeException('separate job'));

        $id = (int) $first['id'];
        self::assertSame(1, $this->driver->retryFailed(id: $id));
        self::assertSame(0, $this->driver->retryFailed(id: $id));
        $retry = $this->driver->reserve();
        self::assertSame($first['payload'], $retry['payload']);
        self::assertSame(1, $retry['attempts']);
        $this->driver->acknowledge($retry);
        self::assertSame('Other', $this->pdo->query("SELECT job_class FROM naf_queue_jobs WHERE state='failed'")->fetchColumn());

        $history = $this->pdo->query("SELECT * FROM naf_queue_job_attempts WHERE job_id=$id ORDER BY id")->fetchAll(PDO::FETCH_ASSOC);
        self::assertSame(['retry', 'failed', 'requeued'], array_column($history, 'outcome'));
        self::assertSame([1, 2, 2], array_column($history, 'attempt'));
        self::assertSame($first['started_at'], $history[0]['started_at']);
        self::assertSame($retry['id'], (string) $history[2]['retry_job_id']);
        self::assertSame('recovered', $this->pdo->query("SELECT outcome FROM naf_queue_job_attempts WHERE job_id=" . (int) $retry['id'])->fetchColumn());
        self::assertSame($first['payload'], json_decode($history[1]['payload'], true));
        self::assertStringContainsString('Validator timed out', $history[1]['error']);
        self::assertStringNotContainsString('secret', json_encode($history));
        self::assertStringNotContainsString('private details', json_encode($history));
    }

    public function testRequeueKeepsFailureWhenKeyIsAlreadyPending(): void
    {
        $this->driver->deadletter('Job', ['_job_id' => 'same', 'value' => 1], new RuntimeException());
        $this->driver->enqueue('Job', ['_job_id' => 'same', 'value' => 2]);
        self::assertSame(0, $this->driver->retryFailed());
        $other = $this->driver->reserve();
        self::assertSame(2, $other['payload']['value']);
        $this->driver->acknowledge($other);
        self::assertSame(1, $this->driver->retryFailed(keep: true));
        self::assertSame(0, $this->driver->retryFailed());
        self::assertSame(1, $this->driver->reserve()['payload']['value']);
        self::assertSame(1, (int) $this->pdo->query("SELECT COUNT(*) FROM naf_queue_jobs WHERE state='failed'")->fetchColumn());
    }

    public function testFailedHistoryWriteRollsBackReleaseAndRetry(): void
    {
        $this->driver->enqueue('Job', []);
        $job   = $this->driver->reserve();
        $error = new RuntimeException();
        foreach (['release', 'requeue'] as $phase) {
            $this->pdo->exec("CREATE TRIGGER reject_history BEFORE INSERT ON naf_queue_job_attempts
                BEGIN SELECT RAISE(ABORT, 'history unavailable'); END");

            try {
                if ($phase === 'release') {
                    $this->driver->release($job, $error, 1, 0);
                } else {
                    $this->driver->retryFailed();
                }
                self::fail('History failure was ignored.');
            } catch (PDOException $exception) {
                self::assertStringContainsString('history unavailable', $exception->getMessage());
            }

            self::assertFalse($this->pdo->inTransaction());
            $expected = $phase === 'release' ? 'reserved' : 'failed';
            self::assertSame([$expected], $this->pdo->query('SELECT state FROM naf_queue_jobs')->fetchAll(PDO::FETCH_COLUMN));
            $this->pdo->exec('DROP TRIGGER reject_history');
            if ($phase === 'release') {
                $this->driver->release($job, $error, 1, 0);
            }
        }
    }

    public function testExpiredAttemptsAreBoundedAndFenced(): void
    {
        $this->driver->enqueue('Job', []);
        $original = $this->driver->reserve(2);
        $this->pdo->exec('UPDATE naf_queue_jobs SET lease_until=0');
        $this->driver->reserve(2);

        try {
            $this->driver->release($original, new RuntimeException(), 1, 0);
            self::fail('Stale reservation was accepted.');
        } catch (RuntimeException $error) {
            self::assertStringContainsString('lease was lost', $error->getMessage());
        }

        $this->pdo->exec('UPDATE naf_queue_jobs SET lease_until=0');

        try {
            $this->driver->reserve(2);
            self::fail('Expired job was reclaimed indefinitely.');
        } catch (RuntimeException $error) {
            self::assertStringContainsString('Reservation expired', $error->getMessage());
        }

        self::assertNull($this->driver->reserve());
        self::assertSame(['expired', 'failed'], $this->pdo->query('SELECT outcome FROM naf_queue_job_attempts ORDER BY id')->fetchAll(PDO::FETCH_COLUMN));
    }

    public function testMalformedExternalPayloadIsQuarantinedAndDoesNotBlockRecovery(): void
    {
        $this->driver->enqueue('Job', []);
        $this->pdo->exec("UPDATE naf_queue_jobs SET payload='malformed'");
        $this->driver->deadletter('Other', [], new RuntimeException());

        try {
            $this->driver->reserve();
            self::fail('Invalid job was reserved.');
        } catch (RuntimeException $error) {
            self::assertStringContainsString('Invalid JSON payload', $error->getMessage());
        }

        self::assertSame(1, $this->driver->retryFailed());
        self::assertSame('Other', $this->driver->reserve()['class']);
        self::assertSame('malformed', $this->pdo->query("SELECT payload FROM naf_queue_jobs WHERE state='failed'")->fetchColumn());
    }

    public function testExistingDatabaseCanUpgradeWithFailedJobs(): void
    {
        $this->pdo->exec('DROP TABLE naf_queue_job_attempts');
        $driver = new PDODriver($this->pdo);
        $driver->deadletter('Legacy', ['_job_id' => 'old'], new RuntimeException());
        $driver->install();
        self::assertSame(1, $driver->retryFailed());
        self::assertSame('Legacy', $driver->reserve()['class']);
        self::assertSame('requeued', $this->pdo->query('SELECT outcome FROM naf_queue_job_attempts')->fetchColumn());
    }

    public function testDirectDeadletterRespectsCallerTransaction(): void
    {
        $this->pdo->beginTransaction();
        $this->driver->deadletter('Job', [], new RuntimeException());
        self::assertTrue($this->pdo->inTransaction());
        $this->pdo->rollBack();
        self::assertSame(0, (int) $this->pdo->query('SELECT COUNT(*) FROM naf_queue_jobs')->fetchColumn());
        self::assertSame(0, (int) $this->pdo->query('SELECT COUNT(*) FROM naf_queue_job_attempts')->fetchColumn());
    }
}

final class SafeFailure extends RuntimeException implements QueueFailureDetailsInterface
{
    public function queueFailureDetails(): string
    {
        return 'Validator timed out';
    }
}
