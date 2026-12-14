<?php

declare(strict_types=1);

namespace Naf\Queue\Dependency;

use PDO;

final readonly class PdoCircuitStorage implements CircuitStorageInterface
{
    public function __construct(private PDO $pdo)
    {
    }

    public function install(): void
    {
        $this->pdo->exec("CREATE TABLE IF NOT EXISTS naf_queue_services (
            name VARCHAR(64) PRIMARY KEY,
            state VARCHAR(16) NOT NULL,
            failures INTEGER NOT NULL DEFAULT 0,
            opened_at BIGINT NULL,
            last_success_at BIGINT NULL,
            last_failure_at BIGINT NULL,
            next_check_at BIGINT NULL,
            last_error VARCHAR(64) NULL,
            interval_seconds INTEGER NOT NULL,
            lease_until BIGINT NULL,
            version BIGINT NOT NULL DEFAULT 0
        )");
    }

    public function initialize(ServiceDependency $service): void
    {
        $sql = "INSERT INTO naf_queue_services(name,state,interval_seconds,next_check_at) VALUES(?,'CLOSED',?,?)";
        $sql .= $this->pdo->getAttribute(PDO::ATTR_DRIVER_NAME) === 'mysql'
            ? ' ON DUPLICATE KEY UPDATE name=name' : ' ON CONFLICT(name) DO NOTHING';
        $this->pdo->prepare($sql)->execute([$service->name, $service->interval, $service->healthInterval ? time() : null]);
    }

    public function get(string $name, bool $lock = false): ?array
    {
        $sql = 'SELECT * FROM naf_queue_services WHERE name=?';
        if ($lock && $this->pdo->getAttribute(PDO::ATTR_DRIVER_NAME) !== 'sqlite') {
            $sql .= ' FOR UPDATE';
        }
        $statement = $this->pdo->prepare($sql);
        $statement->execute([$name]);

        return $statement->fetch(PDO::FETCH_ASSOC) ?: null;
    }

    public function update(array $state, bool $finishProbe = false): bool
    {
        $sql = 'UPDATE naf_queue_services SET state=?, failures=?, opened_at=?, last_success_at=?, last_failure_at=?,
            next_check_at=?, last_error=?, interval_seconds=?, lease_until=?, version=version+1 WHERE name=? AND version=?';
        $params = [$state['state'], $state['failures'], $state['opened_at'], $state['last_success_at'], $state['last_failure_at'],
            $state['next_check_at'], $state['last_error'], $state['interval_seconds'], $state['lease_until'], $state['name'], $state['version']];
        if ($finishProbe) {
            $sql .= ' AND lease_until>?';
            $params[] = time();
        }
        $statement = $this->pdo->prepare($sql);
        $statement->execute($params);

        return $statement->rowCount() === 1;
    }
}
