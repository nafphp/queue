<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

interface CircuitStorageInterface
{
    public function initialize(ServiceDependency $service): void;

    public function get(string $name, bool $lock = false): ?array;

    /** Update only the observed version, optionally requiring a still-valid probe lease. */
    public function update(array $state, bool $finishProbe = false): bool;
}
