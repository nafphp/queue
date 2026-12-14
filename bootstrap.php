<?php

declare(strict_types=1);

use Naf\Queue\Commands\QueueConsumeCommand;
use Naf\Queue\Commands\QueueRetryFailedCommand;
use Naf\Queue\Core\Queue;
use Naf\Queue\Drivers\FileDriver;

use function Naf\app;
use function Naf\CLI\command;
use function Naf\guard;

command()->add(QueueConsumeCommand::class);
command()->add(QueueRetryFailedCommand::class);

app()->container()->set(Queue::class, static fn() => new Queue(
    new FileDriver(app()->getBasePath() . FileDriver::DEFAULT_QUEUE_PATH),
));

if (!guard()->has('safePath')) {
    guard()->register('safePath', function ($path) {
        if (
            $path === ''
            || str_contains($path, '..')
            || str_starts_with($path, '/')
            || str_contains($path, '://')
            || !preg_match('/^[A-Za-z0-9_\/.-]+$/', $path)
        ) {
            throw new InvalidArgumentException('Insecure path detected! Navigation outside of application root is not allowed.');
        }

        return $path;
    });
}
