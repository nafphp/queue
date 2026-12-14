<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use Closure;

final readonly class CallbackHealthCheck implements HealthCheckInterface
{
    private Closure $check;

    public function __construct(callable $check)
    {
        $this->check = Closure::fromCallable($check);
    }

    public function isHealthy(): bool
    {
        return ($this->check)() === true;
    }
}
