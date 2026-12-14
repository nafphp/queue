<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

/** Opt in to a safe diagnostic message for persistent queue history. */
interface QueueFailureDetailsInterface
{
    public function queueFailureDetails(): string;
}
