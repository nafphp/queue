<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

use RuntimeException;

/** The driver quarantined a job before it could be handed to the worker. */
final class JobDeadletteredException extends RuntimeException
{
}
