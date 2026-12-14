<?php

declare(strict_types=1);

namespace Tests\Unit;

use Naf\CLI\Core\Input;
use Naf\CLI\Core\Output;
use Naf\Core\Config;
use Naf\Queue\Commands\QueueConsumeCommand;
use Naf\Queue\Commands\QueueRetryFailedCommand;
use Naf\Queue\Core\Queue;
use Naf\Queue\Core\QueueJobInterface;
use Naf\Queue\Dependency\DependencyUnavailableException;
use Naf\Queue\Dependency\RequiresService;
use Naf\Queue\Drivers\PDODriver;
use Naf\Queue\Drivers\QueueDeadletterDriverInterface;
use Naf\Queue\Drivers\QueueDriverInterface;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use RuntimeException;

use function Naf\app;

final class QueueConsumeCommandTest extends TestCase
{
    public function testWorkerDefersOutageAndProcessesIndependentJobThroughConfig(): void
    {
        $container = app()->container();
        $config    = $container->get(Config::class);
        $previous  = $container->has(Queue::class) ? $container->get(Queue::class) : null;
        $container->set(Config::class, new Config(['queue' => [
            'deadletters'      => 'quarantine',
            'services'         => ['api' => ['probe' => static fn() => true, 'interval' => 60]],
            'probe_on_reserve' => false,
            'max_attempts'     => 1,
        ]]));

        try {
            $db     = new PDO('sqlite::memory:');
            $driver = new PDODriver($db);
            $driver->install();
            $container->set(Queue::class, new Queue($driver));
            $driver->enqueue(DependentProbe::class, []);
            $driver->enqueue(DelayedWorkerProbe::class, []);
            DelayedWorkerProbe::$runs = 0;
            DependentProbe::$runs     = 0;
            $worker                   = $container->make(QueueConsumeCommand::class);
            $input                    = new Input(['--once'], $worker->getDefinition());
            $output                   = $this->createStub(Output::class);
            self::assertSame(0, $worker->run($input, $output));
            self::assertSame(0, $worker->run($input, $output));
            self::assertSame(1, DelayedWorkerProbe::$runs);
            self::assertSame(1, DependentProbe::$runs);
            self::assertSame(0, $db->query('SELECT attempts FROM naf_queue_jobs')->fetchColumn());
            self::assertSame(0, $db->query('SELECT COUNT(*) FROM quarantine')->fetchColumn());
            $db->exec('UPDATE naf_queue_services SET next_check_at=0');
            $driver->checkServices();
            self::assertSame(0, $worker->run($input, $output));
            self::assertSame(2, DependentProbe::$runs);
            self::assertNull($driver->reserve());
        } finally {
            $container->set(Config::class, $config);
            if ($previous === null) {
                $container->reset(Queue::class);
            } else {
                $container->set(Queue::class, $previous);
            }
        }
    }

    public function testWorkerSkipsDelayedJobsAndConsumesThemWhenDue(): void
    {
        $container = app()->container();
        $hadQueue  = $container->has(Queue::class);
        $previous  = $hadQueue ? $container->get(Queue::class) : null;
        $pdo       = new PDO('sqlite::memory:');
        $driver    = new PDODriver($pdo);
        $driver->install();
        $queue = new Queue($driver);
        $container->set(Queue::class, $queue);
        $queue->pushAfter(3600, DelayedWorkerProbe::class);
        DelayedWorkerProbe::$runs = 0;

        try {
            $command = $container->make(QueueConsumeCommand::class);
            $input   = new Input(['--once'], $command->getDefinition());
            self::assertSame(0, $command->run($input, $this->createStub(Output::class)));
            self::assertSame(0, DelayedWorkerProbe::$runs);
            $pdo->exec('UPDATE naf_queue_jobs SET available_at=0');
            self::assertSame(0, $command->run($input, $this->createStub(Output::class)));
            self::assertSame(1, DelayedWorkerProbe::$runs);
            self::assertNull($queue->pop());
        } finally {
            if ($hadQueue) {
                $container->set(Queue::class, $previous);
            } else {
                $container->reset(Queue::class);
            }
        }
    }

    #[TestWith([null])]
    #[TestWith(['custom_failures'])]
    public function testWorkerBackoffAndTargetedRetryCommand(?string $deadletters): void
    {
        $container = app()->container();
        $config    = $container->get(Config::class);
        $previous  = $container->has(Queue::class) ? $container->get(Queue::class) : null;
        $pdo       = new PDO('sqlite::memory:');
        $container->set(Config::class, new Config(['queue' => [
            'deadletters'     => $deadletters,
            'max_attempts'    => 3,
            'retry_delay'     => 10,
            'retry_max_delay' => 16,
        ]]));

        try {
            $driver = new PDODriver($pdo);
            $driver->install();
            $driver->enqueue('MissingWorkerProbe', []);
            $container->set(Queue::class, new Queue($driver));
            $output = $this->createStub(Output::class);
            $worker = $container->make(QueueConsumeCommand::class);
            $input  = new Input(['--once'], $worker->getDefinition());
            foreach ([10, 16] as $limit) {
                $start = time();
                self::assertSame(1, $worker->run($input, $output));
                $due = (int) $pdo->query('SELECT available_at FROM naf_queue_jobs')->fetchColumn();
                self::assertGreaterThanOrEqual($start + $limit / 2, $due);
                self::assertLessThanOrEqual(time() + $limit, $due);
                $pdo->exec('UPDATE naf_queue_jobs SET available_at=0');
            }
            self::assertSame(1, $worker->run($input, $output));
            $driver->deadletter('Other', [], new RuntimeException());
            $table = $deadletters ?? 'naf_queue_jobs';
            self::assertSame([1, 2], $pdo->query("SELECT id FROM $table ORDER BY id")->fetchAll(PDO::FETCH_COLUMN));
            self::assertSame($deadletters === null ? 2 : 0, (int) $pdo->query('SELECT COUNT(*) FROM naf_queue_jobs')->fetchColumn());
            $retry = $container->make(QueueRetryFailedCommand::class);

            foreach ([['--id'], ['--id=0'], ['--id=abc'], ['--id=1', '--id=2'], ['--id=999']] as $arguments) {
                self::assertSame(1, $retry->run(new Input($arguments, $retry->getDefinition()), $output));
            }
            self::assertSame(0, $retry->run(new Input(['--id=1'], $retry->getDefinition()), $output));
            self::assertSame(1, $retry->run(new Input(['--id=1'], $retry->getDefinition()), $output));
            self::assertSame('MissingWorkerProbe', $driver->reserve()['class']);
            self::assertNull($driver->reserve());
            self::assertSame(0, $retry->run(new Input(['--keep'], $retry->getDefinition()), $output));
            self::assertSame('Other', $driver->reserve()['class']);
            self::assertSame('Other', $pdo->query("SELECT job_class FROM $table WHERE id=2")->fetchColumn());
        } finally {
            $container->set(Config::class, $config);
            if ($previous === null) {
                $container->reset(Queue::class);
            } else {
                $container->set(Queue::class, $previous);
            }
        }
    }

    #[TestWith([null])]
    #[TestWith(['custom_failures'])]
    public function testWorkerContinuesAfterQuarantiningInvalidAndExpiredJobs(?string $deadletters): void
    {
        $container = app()->container();
        $previous  = $container->has(Queue::class) ? $container->get(Queue::class) : null;
        $logger    = $container->get(LoggerInterface::class);
        $pdo       = new PDO('sqlite::memory:');
        $driver    = new PDODriver($pdo, deadletters: $deadletters);
        $driver->install();
        $container->set(Queue::class, new Queue($driver));
        $container->set(LoggerInterface::class, new NullLogger());
        $driver->enqueue('Expired', []);
        $driver->reserve();
        $pdo->exec('UPDATE naf_queue_jobs SET attempts=3, lease_until=0');
        $driver->enqueue('Invalid', []);
        $pdo->exec("UPDATE naf_queue_jobs SET payload='null' WHERE job_class='Invalid'");
        $driver->enqueue(DelayedWorkerProbe::class, []);
        DelayedWorkerProbe::$runs = 0;

        try {
            $worker = $container->make(QueueConsumeCommand::class);
            $input  = new Input(['--max-jobs=3', '--max-runtime=3'], $worker->getDefinition());
            self::assertSame(0, $worker->run($input, $this->createStub(Output::class)));
            self::assertSame(1, DelayedWorkerProbe::$runs);
            self::assertSame($deadletters === null ? 2 : 0, (int) $pdo->query("SELECT COUNT(*) FROM naf_queue_jobs WHERE state='failed'")->fetchColumn());
            if ($deadletters !== null) {
                self::assertSame(['Expired', 'Invalid'], $pdo->query('SELECT job_class FROM custom_failures ORDER BY id')->fetchAll(PDO::FETCH_COLUMN));
                self::assertSame(1, $driver->retryFailed());
                self::assertSame('null', $pdo->query('SELECT payload FROM custom_failures')->fetchColumn());
            }
        } finally {
            $container->set(LoggerInterface::class, $logger);
            if ($previous === null) {
                $container->reset(Queue::class);
            } else {
                $container->set(Queue::class, $previous);
            }
        }
    }

    public function testMissingClassReturnsFailureAndDeadlettersWithLegacyDrivers(): void
    {
        $container = app()->container();
        $config    = $container->get(Config::class);
        $logger    = $container->get(LoggerInterface::class);
        $hadQueue  = $container->has(Queue::class);
        $queue     = $hadQueue ? $container->get(Queue::class) : null;
        $driver    = $this->createMockForIntersectionOfInterfaces([QueueDriverInterface::class, QueueDeadletterDriverInterface::class]);
        $driver->expects($this->once())->method('dequeue')->willReturn(['class' => 'MissingReviewJob', 'payload' => []]);
        $driver->expects($this->once())->method('deadletter')->with('MissingReviewJob', [], $this->isInstanceOf(RuntimeException::class));
        $container->set(Config::class, new Config(['queue' => ['max_attempts' => 1, 'retry_delay' => 0]]));
        $container->set(LoggerInterface::class, new NullLogger());
        $container->set(Queue::class, new Queue($driver));

        try {
            $command = $container->make(QueueConsumeCommand::class);
            $status  = $command->run(new Input(['--once'], $command->getDefinition()), $this->createStub(Output::class));
            $this->assertSame(1, $status);
        } finally {
            $container->set(Config::class, $config);
            $container->set(LoggerInterface::class, $logger);
            if ($hadQueue) {
                $container->set(Queue::class, $queue);
            } else {
                $container->reset(Queue::class);
            }
        }
    }
}

final class DelayedWorkerProbe implements QueueJobInterface
{
    public static int $runs = 0;

    public function execute(Output $output): void
    {
        ++self::$runs;
    }
}

#[RequiresService('api')]
final class DependentProbe implements QueueJobInterface
{
    public static int $runs = 0;

    public function execute(Output $output): void
    {
        if (++self::$runs === 1) {
            throw new DependencyUnavailableException('api');
        }
    }
}
