<?php

declare(strict_types=1);

namespace Naf\Queue\Commands;

use Naf\CLI\Core\AbstractCommand;
use Naf\CLI\Core\Input;
use Naf\CLI\Core\Output;
use Naf\Queue\Drivers\PDODriver;
use Naf\Queue\Drivers\QueueDeadletterDriverInterface;

use function Naf\Queue\queue;

class QueueRetryFailedCommand extends AbstractCommand
{
    public const string NAME = 'queue:retry-failed';

    protected function configure(): void
    {
        $this->setTitle('NAF Queue Deadletter Retry')
            ->setDescription('Retry failed jobs')
            ->addOption('keep')
            ->addOption('id', null, true);
    }

    public function run(Input $input, Output $output): int
    {
        $driver = queue()->driver();

        if (! ($driver instanceof QueueDeadletterDriverInterface)) {
            $output->writeLine("❌ This driver does not support deadletter operations.");

            return static::ERROR;
        }

        $keep = $input->getOption('keep') ?? false;
        if (!is_bool($keep)) {
            $output->writeLine('Use --keep once without a value.');

            return static::ERROR;
        }
        $id = $input->getOption('id');
        if ($id === null) {
            $count = $driver->retryFailed($keep);
        } else {
            $validId = is_string($id) && (int) $id > 0 && (string) (int) $id === $id;
            if (!$driver instanceof PDODriver || !$validId) {
                $output->writeLine('Retry by ID requires a PDO queue and one positive integer ID.');

                return static::ERROR;
            }
            $count = $driver->retryFailed($keep, (int) $id);
            if ($count === 0) {
                $output->writeLine("Job $id was not eligible for retry.");

                return static::ERROR;
            }
        }

        $output->writeLine("🔁 Retried $count failed job(s).");

        return static::SUCCESS;
    }
}
