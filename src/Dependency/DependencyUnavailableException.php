<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use RuntimeException;

/** Report only a confirmed dependency outage. External operations must be safe to repeat. */
final class DependencyUnavailableException extends RuntimeException
{
    public function __construct(public readonly string $service)
    {
        parent::__construct('Required queue service unavailable.');
    }
}
