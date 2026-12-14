<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use ReflectionClass;
use Throwable;

final class CircuitBreaker
{
    /** @var array<string, ServiceDependency> */
    private array $services     = [];
    private array $requirements = [];

    public function __construct(private readonly CircuitStorageInterface $store, array $services = [])
    {
        foreach ($services as $name => $settings) {
            if (!is_string($name) || !is_array($settings) || !isset($settings['probe'])) {
                throw new DependencyConfigurationException('Each queue service needs a name and a probe.');
            }
            $this->register(new ServiceDependency($name, ...$settings));
        }
    }

    public function register(ServiceDependency $service): void
    {
        if (isset($this->services[$service->name])) {
            throw new DependencyConfigurationException("Duplicate queue service: $service->name.");
        }
        $this->services[$service->name] = $service;
    }

    /** Only trusted class declarations decide which dependencies apply, including for external producers. */
    public function requirements(string $class): array
    {
        if (isset($this->requirements[$class])) {
            return $this->requirements[$class];
        }
        if (!class_exists($class)) {
            return []; // The worker handles a missing job class as an ordinary job failure.
        }
        $names = [];
        foreach ((new ReflectionClass($class))->getAttributes(RequiresService::class) as $attribute) {
            $name = $attribute->newInstance()->name;
            if (!isset($this->services[$name])) {
                $label = preg_match('/^[a-zA-Z0-9_.-]{1,64}\z/', $name) ? $name : '(invalid name)';
                throw new DependencyConfigurationException("Unregistered queue service $label required by $class.");
            }
            $names[$name] = $name;
        }
        sort($names);

        return $this->requirements[$class] = $names;
    }

    private function state(ServiceDependency $service, bool $lock = false): array
    {
        $state = $this->store->get($service->name, $lock);
        if ($state === null) {
            $this->store->initialize($service);
            $state = $this->store->get($service->name, $lock);
        }

        return $state;
    }

    /** Lock in a consistent order, in the same short transaction as the job claim. */
    public function available(array $names, callable $activeJobs): bool
    {
        foreach ($names as $name) {
            $service = $this->services[$name];
            if ($this->state($service, true)['state'] !== 'CLOSED'
                || ($service->maxConcurrentJobs !== null && $activeJobs($name) >= $service->maxConcurrentJobs)) {
                return false;
            }
        }

        return true;
    }

    /** The version fences late results. No row lock or transaction spans network I/O. */
    public function tick(): void
    {
        foreach ($this->services as $service) {
            $state  = $this->state($service);
            $now    = time();
            $closed = $state['state'] === 'CLOSED';
            if ($state['lease_until'] > $now || ($closed && !$service->healthInterval)
                || ($state['lease_until'] === null && $state['next_check_at'] > $now)) {
                continue;
            }
            if (!$closed) {
                $state['state'] = 'HALF_OPEN';
            }
            $state['lease_until'] = $now + $service->leaseSeconds;
            if (!$this->store->update($state)) {
                continue;
            }
            ++$state['version'];

            try {
                $healthy = $service->probe->isHealthy();
            } catch (Throwable) {
                // Transport exceptions can carry URLs, tokens and credentials.
                $healthy = false;
            }
            $due                  = $state['next_check_at'];
            $state['lease_until'] = null;
            if ($healthy) {
                $state['state']            = 'CLOSED';
                $state['failures']         = 0;
                $state['opened_at']        = $state['last_error'] = null;
                $state['last_success_at']  = time();
                $state['interval_seconds'] = $service->interval;
                $state['next_check_at']    = $service->healthInterval ? time() + $service->healthInterval : null;
            } else {
                $this->failed($state, $service, 'health_check_failed');
            }
            // Preserve a fixed cadence when a minute ticker or a busy worker runs slightly late.
            $period = $healthy ? $service->healthInterval : $service->interval;
            if ($period && $due && $due <= $now && $service->maxInterval === null && $state['next_check_at']
                && (($healthy && $closed) || (!$healthy && !$closed))) {
                $state['next_check_at'] = $due + (intdiv(time() - $due, $period) + 1) * $period;
            }
            $this->store->update($state, true);
        }
    }

    private function failed(array &$state, ServiceDependency $service, string $reason): void
    {
        $state['last_error']      = $reason;
        $state['last_failure_at'] = time();
        ++$state['failures'];
        if ($state['state'] === 'CLOSED' && $state['failures'] < $service->failureThreshold) {
            $state['next_check_at'] = $service->healthInterval ? time() + $service->healthInterval : null;

            return;
        }

        $interval = $service->interval;
        $delay    = $interval;
        if ($state['state'] === 'HALF_OPEN' && $service->maxInterval !== null) {
            $interval = min($service->maxInterval, max($interval, (int) $state['interval_seconds'] * 2));
            $delay    = random_int(max($delay, intdiv($interval, 2)), $interval);
        }
        $state['state'] = 'OPEN';
        $state['opened_at'] ??= time();
        $state['interval_seconds'] = $interval;
        $state['next_check_at']    = time() + $delay;
    }

    /** Called with the job fenced and inside the driver's transaction. */
    public function unavailable(string $name): int
    {
        $service = $this->services[$name];
        $state   = $this->state($service, true);
        if ($state['state'] !== 'CLOSED') {
            return 0;
        }
        $state['lease_until'] = null;
        $this->failed($state, $service, 'dependency_unavailable');
        $this->store->update($state);

        // A below-threshold failure must not spin on the same job.
        return $state['state'] === 'CLOSED' ? $service->interval : 0;
    }

    public function succeeded(array $names): void
    {
        foreach ($names as $name) {
            $state = $this->state($this->services[$name], true);
            if ($state['state'] === 'CLOSED' && $state['failures'] > 0) {
                $state['failures']   = 0;
                $state['last_error'] = $state['lease_until'] = null;
                $this->store->update($state);
            }
        }
    }

    public function status(): array
    {
        $result = [];
        foreach ($this->services as $service) {
            $state                   = $this->state($service);
            $state['outage_seconds'] = $state['opened_at'] === null ? 0 : max(0, time() - $state['opened_at']);
            $state['checking']       = $state['lease_until'] > time();
            $state['blocked_jobs']   = 0;
            $result[$service->name]  = $state;
        }

        return $result;
    }
}
