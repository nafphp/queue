<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use Attribute;
use ReflectionClass;

#[Attribute(Attribute::TARGET_CLASS | Attribute::IS_REPEATABLE)]
final readonly class RequiresService
{
    public function __construct(public string $name)
    {
    }

    /** Drivers without a persistent claim must refuse before deleting the message. */
    public static function requireNoServices(string $class): void
    {
        if (class_exists($class) && (new ReflectionClass($class))->getAttributes(self::class)) {
            throw new DependencyConfigurationException('Service dependencies require the PDO queue driver.');
        }
    }
}
