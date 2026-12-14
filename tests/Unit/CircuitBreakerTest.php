<?php

declare(strict_types=1);

namespace Tests\Unit;

use Naf\Queue\Dependency\DependencyConfigurationException;
use Naf\Queue\Dependency\DependencyUnavailableException;
use Naf\Queue\Dependency\RequiresService;
use Naf\Queue\Drivers\PDODriver;
use PDO;
use PDOStatement;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class CircuitBreakerTest extends TestCase
{
    private PDO $db;
    private PDODriver $driver;
    private bool $healthy = false;
    private int $checks   = 0;

    protected function setUp(): void
    {
        $this->db     = new PDO('sqlite::memory:');
        $this->driver = $this->worker();
        $this->driver->install();
    }

    private function worker(): PDODriver
    {
        return new PDODriver($this->db, deadletters: 'quarantine', services: [
            'api' => ['probe' => function (): bool {
                ++$this->checks;
                self::assertFalse($this->db->inTransaction());

                return $this->healthy;
            }, 'interval' => 60],
            'mail' => ['probe' => static fn() => true],
        ]);
    }

    public function testOutageSkipsAllDependentClassesWithoutConsumingAttempts(): void
    {
        $driver = $this->driver;
        $driver->enqueue(ApiJob::class, []);
        $first = $driver->reserve();
        $driver->release($first, new DependencyUnavailableException('api'), 1, 0);
        $driver->enqueue(BothJob::class, []);
        $this->db->prepare("INSERT INTO naf_queue_jobs (job_class, payload, available_at, created_at) VALUES (?, ?, 0, 0)")
            ->execute([ApiJob::class, '{"dependencies":[],"_attempts":100}']);
        $driver->enqueue('Local', []);
        $driver->enqueueAt(ApiJob::class, [], time() + 100);
        $driver->deadletter(ApiJob::class, [], new RuntimeException());
        self::assertSame(1, $driver->retryFailed());
        $worker = $this->worker();
        $local  = $worker->reserve();
        self::assertSame('Local', $local['class']);
        $worker->acknowledge($local);
        self::assertNull($worker->reserve());
        self::assertSame(4, $driver->serviceStatus()['api']['blocked_jobs']);
        self::assertSame(0, $driver->serviceStatus()['mail']['blocked_jobs']);
        self::assertSame(0, $this->checks);
        self::assertSame(0, $this->db->query('SELECT SUM(attempts) FROM naf_queue_jobs')->fetchColumn());
        self::assertSame(0, $this->db->query('SELECT COUNT(*) FROM quarantine')->fetchColumn());
        $this->db->exec("UPDATE naf_queue_services SET next_check_at=0 WHERE name='api'");
        self::assertNull($worker->reserve());
        self::assertNull($driver->reserve());
        self::assertSame(1, $this->checks);
        self::assertSame('OPEN', $worker->serviceStatus()['api']['state']);
        $this->healthy = true;
        $this->db->exec("UPDATE naf_queue_services SET next_check_at=0 WHERE name='api'");
        $retry = $driver->reserve();
        self::assertSame(2, $this->checks);
        self::assertSame($first['id'], $retry['id']);
        self::assertSame(1, $retry['attempts']);
        self::assertSame('CLOSED', $worker->serviceStatus()['api']['state']);
        $driver->release($retry, new RuntimeException(), 1, 0);
        self::assertSame(1, $this->db->query('SELECT COUNT(*) FROM quarantine')->fetchColumn());
    }

    public function testSkippingABlockedClassReleasesLocksBeforeScanningAgain(): void
    {
        $file = tmpfile();
        $dsn  = 'sqlite:' . stream_get_meta_data($file)['uri'];
        $db   = new class ($dsn) extends PDO {
            public PDODriver $producer;

            public function prepare(string $query, array $options = []): PDOStatement|false
            {
                // Interleave a second connection exactly between the blocked class and the next scan.
                if (str_contains($query, 'job_class NOT IN')) {
                    $this->producer->enqueueAt('Local', [], 0);
                }

                return parent::prepare($query, $options);
            }
        };
        $db->producer = new PDODriver(new PDO($dsn, options: [PDO::ATTR_TIMEOUT => 0]));
        $worker       = new PDODriver($db, services: ['api' => ['probe' => static fn() => false]]);
        $worker->install();
        $worker->enqueue(ApiJob::class, []);
        $worker->deferUnavailable($worker->reserve(), new DependencyUnavailableException('api'));

        $job = $worker->reserve();
        self::assertSame('Local', $job['class']);
        $worker->acknowledge($job);
        self::assertFalse($db->inTransaction());
        self::assertSame([0], $db->query('SELECT attempts FROM naf_queue_jobs')->fetchAll(PDO::FETCH_COLUMN));
    }

    public function testServiceCapacityIsSharedAcrossClassesAndReleasedOnExpiry(): void
    {
        $services = [
            'api'  => ['probe' => static fn() => true, 'maxConcurrentJobs' => 1],
            'mail' => ['probe' => static fn() => true],
        ];
        $a = new PDODriver($this->db, services: $services);
        $b = new PDODriver($this->db, services: $services);
        $a->enqueue(ApiJob::class, []);
        $a->enqueue(BothJob::class, []);
        $a->enqueue('Local', []);
        $job = $a->reserve();
        self::assertSame(ApiJob::class, $job['class']);
        $local = $b->reserve();
        self::assertSame('Local', $local['class']);
        $b->acknowledge($local);
        self::assertNull($b->reserve());
        self::assertSame(0, $this->db->query('SELECT attempts FROM naf_queue_jobs WHERE id=2')->fetchColumn());
        $this->db->exec('UPDATE naf_queue_jobs SET lease_until=0 WHERE id=1');
        $recovered = $b->reserve();
        self::assertSame($job['id'], $recovered['id']);
        $b->acknowledge($recovered);
        self::assertSame(BothJob::class, $a->reserve()['class']);
    }

    public function testThresholdResetsOnSuccessAndOtherDependencyCanBlock(): void
    {
        $driver = new PDODriver($this->db, services: [
            'api'  => ['probe' => static fn() => true],
            'mail' => ['probe' => static fn() => false, 'failureThreshold' => 2, 'interval' => 30, 'maxInterval' => 40],
        ]);
        for ($i = 0; $i < 5; ++$i) {
            $driver->enqueue(BothJob::class, []);
        }
        $down = new DependencyUnavailableException('mail');
        $driver->release($driver->reserve(), $down, 1, 0);
        self::assertSame(1, $driver->serviceStatus()['mail']['failures']);
        $driver->acknowledge($driver->reserve());
        self::assertSame(0, $driver->serviceStatus()['mail']['failures']);
        $driver->release($driver->reserve(), $down, 1, 0);
        $driver->release($driver->reserve(), $down, 1, 0);
        self::assertNull($driver->reserve());
        $driver->enqueue(ApiJob::class, []);
        self::assertSame(ApiJob::class, $driver->reserve()['class']);
        $this->db->exec("UPDATE naf_queue_services SET next_check_at=0 WHERE name='mail'");
        $driver->checkServices();
        $state = $driver->serviceStatus()['mail'];
        self::assertSame('OPEN', $state['state']);
        self::assertSame(40, $state['interval_seconds']);
        self::assertLessThanOrEqual(40, $state['next_check_at'] - $state['last_failure_at']);
    }

    public function testScheduledChecksDoNotDependOnAnExecutableJob(): void
    {
        $driver = new PDODriver($this->db, services: ['api' => [
            'probe'          => static fn() => throw new RuntimeException('secret'),
            'healthInterval' => 60,
        ]], probeOnReserve: false);
        self::assertNull($driver->reserve());
        self::assertSame('CLOSED', $driver->serviceStatus()['api']['state']);
        $driver->checkServices();
        $state = $driver->serviceStatus()['api'];
        self::assertSame('OPEN', $state['state']);
        self::assertSame('health_check_failed', $state['last_error']);
        self::assertStringNotContainsString('secret', json_encode($state));
        $driver->enqueue(ApiJob::class, []);
        $this->db->exec("UPDATE naf_queue_services SET next_check_at=0 WHERE name='api'");
        self::assertNull($driver->reserve());
        self::assertSame(1, $driver->serviceStatus()['api']['failures']);
    }

    public function testStaleWorkerCannotPauseServiceOrRefundNewReservation(): void
    {
        $this->driver->enqueue(ApiJob::class, []);
        $first = $this->driver->reserve();
        $this->db->exec('UPDATE naf_queue_jobs SET lease_until=0');
        $this->driver->reserve();

        try {
            $this->driver->release($first, new DependencyUnavailableException('api'), 1, 0);
            self::fail('Expected stale lease.');
        } catch (RuntimeException $error) {
            self::assertStringContainsString('lease was lost', $error->getMessage());
        }
        self::assertSame('CLOSED', $this->driver->serviceStatus()['api']['state']);
        self::assertSame(2, $this->db->query('SELECT attempts FROM naf_queue_jobs')->fetchColumn());
    }

    public function testUnknownServiceIsReportedWithoutLosingOrBlockingOtherJobs(): void
    {
        $this->driver->enqueue(UnknownJob::class, []);
        $this->driver->enqueue('Independent', []);
        self::assertSame('Independent', $this->driver->reserve()['class']);

        try {
            $this->driver->reserve();
            self::fail('Missing registration.');
        } catch (DependencyConfigurationException $error) {
            self::assertStringContainsString('unknown', $error->getMessage());
        }
        self::assertSame(0, $this->db->query('SELECT attempts FROM naf_queue_jobs WHERE id=1')->fetchColumn());
    }

    public function testProbeLeaseIsExclusiveExpiresAndRejectsLateResults(): void
    {
        $this->driver->enqueue(ApiJob::class, []);
        $this->driver->release($this->driver->reserve(), new DependencyUnavailableException('api'), 1, 0);
        $this->db->exec("UPDATE naf_queue_services SET next_check_at=0 WHERE name='api'");
        $this->healthy = true;
        $states        = [];
        $slow          = new PDODriver($this->db, services: ['api' => ['probe' => function () use (&$states): bool {
            $states[] = $this->driver->serviceStatus()['api']['state'];
            $this->driver->checkServices();
            $states[] = $this->checks;
            $this->db->exec("UPDATE naf_queue_services SET lease_until=0 WHERE name='api'");
            $this->driver->checkServices();
            throw new RuntimeException('private');
        }]]);
        $slow->checkServices();
        self::assertSame(['HALF_OPEN', 0], $states);
        self::assertSame(1, $this->checks);
        self::assertSame('CLOSED', $this->driver->serviceStatus()['api']['state']);
    }

    public function testOnlyDeclaredFailuresAreRefundedAndNormalRetryHistorySurvives(): void
    {
        $this->driver->enqueue(ApiJob::class, []);
        $this->driver->release($this->driver->reserve(), new DependencyUnavailableException('mail'), 2, 0);
        $this->driver->release($this->driver->reserve(), new DependencyUnavailableException('api'), 2, 0);
        self::assertSame(1, $this->db->query('SELECT attempts FROM naf_queue_jobs')->fetchColumn());
        self::assertSame(['retry'], $this->db->query('SELECT outcome FROM naf_queue_job_attempts')->fetchAll(PDO::FETCH_COLUMN));
        self::assertSame('CLOSED', $this->driver->serviceStatus()['mail']['state']);
        self::assertSame('OPEN', $this->driver->serviceStatus()['api']['state']);
    }
}

#[RequiresService('api')]
final class ApiJob
{
}

#[RequiresService('mail')]
#[RequiresService('api')]
final class BothJob
{
}

#[RequiresService('unknown')]
final class UnknownJob
{
}
