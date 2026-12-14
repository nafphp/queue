<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use InvalidArgumentException;

/** A listening port proves reachability only. */
final readonly class TcpHealthCheck implements HealthCheckInterface
{
    public function __construct(private string $host, private int $port, private float $timeout = 2)
    {
        if ($host === '' || $port < 1 || $port > 65535 || $timeout <= 0 || !is_finite($timeout)) {
            throw new InvalidArgumentException('Invalid TCP health check.');
        }
    }

    public function isHealthy(): bool
    {
        $connection = @stream_socket_client("tcp://{$this->host}:{$this->port}", timeout: $this->timeout);
        if (!$connection) {
            return false;
        }
        fclose($connection);

        return true;
    }
}
