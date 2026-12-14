<?php

declare(strict_types=1);

namespace Naf\Queue\Drivers;

use InvalidArgumentException;
use JsonException;
use Naf\Queue\Decorators\Drivers\ChannelDeadletterDriverInterface;
use Naf\Queue\Decorators\Drivers\ChannelDriver;
use Naf\Queue\Decorators\Drivers\ChannelQueueDriverInterface;
use Naf\Queue\Dependency\DependencyConfigurationException;
use Naf\Queue\Dependency\RequiresService;
use Random\RandomException;
use RuntimeException;
use Throwable;

use function Naf\app;
use function Naf\config;
use function Naf\guard;

class FileDriver implements QueueDriverInterface, QueueDeadletterDriverInterface, ChannelQueueDriverInterface, ChannelDeadletterDriverInterface
{
    public const string DEFAULT_QUEUE_PATH      = '/storage/queue';
    public const string DEFAULT_DEADLETTER_PATH = '/storage/queue/deadletter';
    private readonly ?string $deadLetterPath;

    /**
     * @param string|null $queuePath
     * @param string|null $deadLetterPath
     */
    public function __construct(
        private readonly ?string $queuePath = null,
        ?string $deadLetterPath = null,
    ) {
        $path = $deadLetterPath ?? config('queue:deadletters');
        if ($path !== null && (!is_string($path) || trim($path) === '' || strpbrk($path, "\0*?[") !== false || str_contains($path, '://'))) {
            throw new InvalidArgumentException('queue:deadletters must be a local directory.');
        }
        if ($path !== null && $deadLetterPath === null && !str_starts_with($path, '/') && !preg_match('~^[A-Za-z]:[\\\\/]~', $path)) {
            $path = app()->getBasePath() . '/' . $path;
        }
        if ($path !== null) {
            $live = $queuePath ?? config('queue:path', app()->getBasePath() . self::DEFAULT_QUEUE_PATH);
            // Sharing a directory would let a worker consume failures without a manual retry.
            if (is_file($path) || (realpath($path) ?: rtrim($path, '/')) === (realpath($live) ?: rtrim($live, '/'))) {
                throw new InvalidArgumentException('Dead letters require their own directory.');
            }
        }
        $this->deadLetterPath = $path;
    }

    /**
     * @param string $class
     * @param array  $payload
     *
     * @return void
     * @throws JsonException
     * @throws RandomException
     */
    public function enqueue(string $class, array $payload): void
    {
        $this->enqueueTo(ChannelDriver::DEFAULT_CHANNEL, $class, $payload);
    }

    /**
     * @param string $channel
     * @param string $class
     * @param array  $payload
     *
     * @throws JsonException
     * @throws RandomException
     */
    public function enqueueTo(string $channel, string $class, array $payload): void
    {
        $this->writeJob($channel, $class, $payload, []);
    }

    private function writeJob(string $channel, string $class, array $payload, array $errors): void
    {
        $path = $this->channelPath($channel);
        if (!is_dir($path)) {
            mkdir($path, 0755, true);
        }

        $id                 = guard()->safePath($payload['_job_id'] ?? bin2hex(random_bytes(8)));
        $payload['_job_id'] = $id;

        $data = ['class' => $class, 'payload' => $payload];
        if ($errors !== []) {
            $data['errors'] = $errors;
        }
        $this->publish("$path/$id.job", $data);
    }

    private function publish(string $final, array $data): void
    {
        $tmp  = $final . '.tmp';
        $json = json_encode($data, JSON_PRETTY_PRINT | JSON_THROW_ON_ERROR);
        if (file_put_contents($tmp, $json) !== strlen($json) || !rename($tmp, $final)) {
            throw new RuntimeException('Could not publish queue job.');
        }
    }

    /**
     * @return array|null
     */
    public function dequeue(): ?array
    {
        return $this->dequeueFrom(ChannelDriver::DEFAULT_CHANNEL);
    }

    /**
     * @param string $channel
     *
     * @return array|null
     */
    public function dequeueFrom(string $channel): ?array
    {
        $path  = $this->channelPath($channel);
        $files = glob($path . '/*.job') ?: [];
        if ($files === []) {
            return null;
        }

        sort($files);
        $unsupported = null;

        foreach ($files as $file) {
            $claimed = $file . '.lock';

            if (!@rename($file, $claimed)) {
                continue;
            } // Claim job

            $json = @file_get_contents($claimed);
            $data = $json ? json_decode($json, true) : null;

            if (is_array($data) && is_string($data['class'] ?? null)) {
                try {
                    RequiresService::requireNoServices($data['class']);
                } catch (DependencyConfigurationException $error) {
                    rename($claimed, $file);
                    $unsupported = $error;
                    continue;
                }
                @unlink($claimed);

                return $data;
            }

            // Probably corrupted, move to /corrupted for later investigation
            $corrupted = $path . '/corrupted';
            if (!is_dir($corrupted)) {
                mkdir($corrupted, 0755, true);
            }
            @rename($claimed, $corrupted . '/' . basename($file));
        }

        if ($unsupported !== null) {
            throw $unsupported;
        }

        return null;
    }

    /**
     * @param string     $class
     * @param array      $payload
     * @param Throwable  $exception
     *
     * @return void
     * @throws RandomException
     */
    public function deadletter(string $class, array $payload, Throwable $exception): void
    {
        // Backwards compatible: default channel
        $this->deadletterTo(ChannelDriver::DEFAULT_CHANNEL, $class, $payload, $exception);
    }

    /**
     * @param string    $channel
     * @param string    $class
     * @param array     $payload
     * @param Throwable $exception
     *
     * @return void
     * @throws RandomException
     */
    public function deadletterTo(string $channel, string $class, array $payload, Throwable $exception): void
    {
        $this->failAttempt($channel, compact('class', 'payload'), $exception, (int) ($payload['_attempts'] ?? 0) + 1, true);
    }

    /** Keep errors on the envelope so requeued jobs receive only their original arguments. */
    public function failAttempt(string $channel, array $job, Throwable $exception, int $attempt, bool $final): void
    {
        $class    = $job['class'];
        $payload  = $job['payload'];
        $errors   = $job['errors'] ?? [];
        $errors[] = ['attempt' => $attempt, 'recorded_at' => time(), 'error' => FailureDetails::describe($exception)];
        if (!$final) {
            $payload['_attempts'] = $attempt;
            $this->writeJob($channel, $class, $payload, $errors);

            return;
        }
        unset($payload['_attempts']);
        $path = $this->deadletterChannelPath($channel);

        if (!is_dir($path)) {
            mkdir($path, 0755, true);
        }

        $id                 = guard()->safePath($payload['_job_id'] ?? ('rand_' . bin2hex(random_bytes(8))));
        $payload['_job_id'] = $id;

        $this->publish("$path/$id.job", [
            'id'        => $id,
            'channel'   => $channel,
            'class'     => $class,
            'payload'   => $payload,
            'errors'    => $errors,
            'error'     => $exception->getMessage(),
            'trace'     => $exception->getTraceAsString(),
            'failed_at' => date('c'),
        ]);
    }

    /**
     * @param bool $keep
     *
     * @return int
     */
    public function retryFailed(bool $keep = false): int
    {
        return $this->retryFailedFrom(ChannelDriver::DEFAULT_CHANNEL, $keep);
    }

    /**
     * @param string $channel
     * @param bool   $keep
     *
     * @return int
     */
    public function retryFailedFrom(string $channel, bool $keep = false): int
    {
        $path = $this->deadletterChannelPath($channel);

        if (!is_dir($path)) {
            return 0;
        }

        $files = glob($path . '/*.job') ?: [];
        $count = 0;

        foreach ($files as $file) {
            $data = json_decode(file_get_contents($file), true);

            if (!is_string($data['class'] ?? null) || !is_array($data['payload'] ?? null) || !is_array($data['errors'] ?? [])) {
                continue;
            }

            $payload = $data['payload'];
            if (isset($payload['_job_id']) && is_file($this->channelPath($channel) . '/' . guard()->safePath($payload['_job_id']) . '.job')) {
                continue;
            }
            unset($payload['_attempts']);
            $errors = $data['errors'] ?? [];
            if ($errors === [] && isset($data['error'])) {
                // Older files only had a top-level error and an ISO timestamp.
                $errors[] = ['error' => $data['error'], 'recorded_at' => isset($data['failed_at']) ? strtotime($data['failed_at']) : null];
            }

            // Important: back into the same channel
            $this->writeJob($channel, $data['class'], $payload, $errors);
            $count++;

            if (!$keep) {
                unlink($file);
            }
        }

        return $count;
    }

    /**
     * @param string $channel
     *
     * @return string
     */
    private function deadletterChannelPath(string $channel): string
    {
        $channel = guard()->safePath($channel);

        $default = app()->getBasePath() . self::DEFAULT_DEADLETTER_PATH;
        $base    = $this->deadLetterPath ?? config('queue:deadletterPath', $default);

        return rtrim($base, '/') . '/' . $channel;
    }

    /**
     * @param string $channel
     *
     * @return string
     */
    private function channelPath(string $channel): string
    {
        $channel  = guard()->safePath($channel);
        $basePath = app()->getBasePath() . self::DEFAULT_QUEUE_PATH;
        $path     = $this->queuePath ?? config('queue:path', $basePath);

        return rtrim($path, '/') . '/' . $channel;
    }
}
