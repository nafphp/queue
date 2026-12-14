<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

interface HealthCheckInterface
{
    /** Implementations must bound their I/O and avoid exposing remote diagnostics. */
    public function isHealthy(): bool;
}
