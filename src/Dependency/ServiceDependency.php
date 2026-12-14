<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

final readonly class ServiceDependency
{
    public HealthCheckInterface $probe;

    public function __construct(
        public string $name,
        HealthCheckInterface|callable $probe,
        public int $interval = 60,
        public int $failureThreshold = 1,
        public ?int $maxInterval = null,
        public int $healthInterval = 0,
        public int $leaseSeconds = 10,
        public ?int $maxConcurrentJobs = null,
    ) {
        if (!preg_match('/^[a-z][a-z0-9_.-]{0,63}\z/', $name) || $failureThreshold < 1
            || $interval < 1 || ($maxInterval !== null && $maxInterval < $interval)
            || $healthInterval < 0 || $leaseSeconds < 1 || ($maxConcurrentJobs !== null && $maxConcurrentJobs < 1)) {
            throw new DependencyConfigurationException('Invalid queue service name, threshold or interval.');
        }
        $this->probe = $probe instanceof HealthCheckInterface ? $probe : new CallbackHealthCheck($probe);
    }
}
