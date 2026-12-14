<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use InvalidArgumentException;

final readonly class HttpHealthCheck implements HealthCheckInterface
{
    public function __construct(private string $url, private float $timeout = 2)
    {
        if (!preg_match('~^https?://~i', $url) || !filter_var($url, FILTER_VALIDATE_URL) || $timeout <= 0 || !is_finite($timeout)) {
            throw new InvalidArgumentException('Invalid HTTP health check.');
        }
    }

    public function isHealthy(): bool
    {
        $context = stream_context_create(['http' => ['timeout' => $this->timeout, 'follow_location' => 0]]);
        $stream  = @fopen($this->url, 'rb', false, $context);
        if (!$stream) {
            return false;
        }
        $status = stream_get_meta_data($stream)['wrapper_data'][0] ?? '';
        fclose($stream);

        return preg_match('~^HTTP/\S+ 2\d\d\b~', $status) === 1;
    }
}
