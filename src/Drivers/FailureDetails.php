<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

use Throwable;

/** @internal Shared diagnostic format for persistent attempt metadata. */
final class FailureDetails
{
    public static function describe(Throwable $error): string
    {
        // Exception messages and stack traces can contain connection strings and user data.
        $class  = explode("\0", $error::class, 2)[0];
        $reason = $class . ' (code ' . (int) $error->getCode() . ')';
        if ($error instanceof QueueFailureDetailsInterface) {
            try {
                $reason .= ': ' . $error->queueFailureDetails();
            } catch (Throwable) {
                // Diagnostics must not prevent release of the reservation.
                return $reason;
            }
        }

        $reason = substr($reason, 0, 4000);

        return preg_match('//u', $reason) ? str_replace("\0", '', $reason) : $class;
    }
}
