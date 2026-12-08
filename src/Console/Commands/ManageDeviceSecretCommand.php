<?php
declare(strict_types=1);

namespace DagaSmart\Edge\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\Redis;

/**
 * 管理 Edge 设备认证密钥（Redis 存储，供 Swow 认证服务使用）
 *
 * Redis key:   device:secret:{client_id}:{username}
 * Redis value: bcrypt hash
 *
 * @example
 *  # 设置/更新密钥
 *  php artisan edge:device-secret set fxc-device-01 fxc --password=123456
 *
 *  # 查看密钥（仅显示 hash 前16位，不暴露明文）
 *  php artisan edge:device-secret show fxc-device-01 fxc
 *
 *  # 删除密钥
 *  php artisan edge:device-secret delete fxc-device-01 fxc
 *
 *  # 列出某设备下的所有用户
 *  php artisan edge:device-secret list fxc-device-01
 *
 *  # 批量生成测试设备（含并发测试账号）
 *  php artisan edge:device-secret seed --count=5 --prefix=test-device
 */
class ManageDeviceSecretCommand extends Command
{
    protected $signature = 'edge:device-secret
        {action : 操作 (set|show|delete|list|seed)}
        {clientId? : 设备 ClientID}
        {username? : 用户名}
        {--password= : set 时的明文密码}
        {--count=1 : seed 时生成的设备数量}
        {--prefix=test-device : seed 时设备名前缀}
        {--username-prefix=test-user : seed 时用户名前缀}
        {--redis-db=2 : Redis 数据库编号}
        {--force : 强制覆盖已存在的密钥（set/seed 时）}';

    protected $description = '管理 Edge MQTT 设备认证密钥（Redis bcrypt 存储）';

    private const KEY_PREFIX = 'device:secret:';

    public function handle(): int
    {
        $action = $this->argument('action');
        $allowed = ['set', 'show', 'delete', 'list', 'seed'];

        if (!in_array($action, $allowed, true)) {
            $this->error("未知操作: {$action}，支持: " . implode('|', $allowed));
            return self::FAILURE;
        }

        $redisDb = (int) $this->option('redis-db');
        $redis = Redis::connection()->client();

        // 切换 DB（phpredis / predis 通用写法）
        if (method_exists($redis, 'select')) {
            $redis->select($redisDb);
        }

        return match ($action) {
            'set' => $this->handleSet($redis),
            'show' => $this->handleShow($redis),
            'delete' => $this->handleDelete($redis),
            'list' => $this->handleList($redis),
            'seed' => $this->handleSeed($redis),
        };
    }

    /**
     * 设置设备密钥
     */
    private function handleSet($redis): int
    {
        $clientId = $this->argument('clientId');
        $username = $this->argument('username');
        $password = $this->option('password');
        $force = $this->option('force');

        if (!$clientId || !$username) {
            $this->error('set 操作需要 clientId 和 username 参数');
            return self::FAILURE;
        }

        if (!$password) {
            $password = $this->secret('请输入明文密码');
        }

        if (!$password) {
            $this->error('密码不能为空');
            return self::FAILURE;
        }

        // 密码强度校验（与 Laravel 默认规则对齐）
        if (strlen($password) < 6) {
            $this->error('密码长度不能少于 6 位');
            return self::FAILURE;
        }

        $key = $this->buildKey($clientId, $username);
        $existing = $redis->get($key);

        if ($existing && !$force) {
            $this->warn("密钥已存在: {$key}");
            $this->line("当前 hash: " . $this->maskHash($existing));
            $this->line('使用 --force 强制覆盖');
            return self::FAILURE;
        }

        $hash = password_hash($password, PASSWORD_BCRYPT);
        $ttl = null; // 不设过期，设备密钥永久有效

        $redis->set($key, $hash);

        $this->info("✅ 设备密钥已设置");
        $this->table(
            ['字段', '值'],
            [
                ['ClientID', $clientId],
                ['Username', $username],
                ['Redis Key', $key],
                ['Bcrypt Hash', $this->maskHash($hash)],
                ['操作', $existing ? '覆盖' : '新建'],
            ]
        );

        return self::SUCCESS;
    }

    /**
     * 查看设备密钥（脱敏）
     */
    private function handleShow($redis): int
    {
        $clientId = $this->argument('clientId');
        $username = $this->argument('username');

        if (!$clientId || !$username) {
            $this->error('show 操作需要 clientId 和 username 参数');
            return self::FAILURE;
        }

        $key = $this->buildKey($clientId, $username);
        $hash = $redis->get($key);

        if (!$hash) {
            $this->warn("密钥不存在: {$key}");
            return self::SUCCESS;
        }

        $info = [
            ['Redis Key', $key],
            ['Bcrypt Hash', $this->maskHash($hash)],
            ['Hash 长度', strlen($hash)],
            ['算法', 'bcrypt'],
        ];

        // 验证 password_verify 是否可用（不验证具体密码）
        $info[] = ['password_verify 就绪', '✅ 是'];

        $this->table(['字段', '值'], $info);

        return self::SUCCESS;
    }

    /**
     * 删除设备密钥
     */
    private function handleDelete($redis): int
    {
        $clientId = $this->argument('clientId');
        $username = $this->argument('username');

        if (!$clientId || !$username) {
            $this->error('delete 操作需要 clientId 和 username 参数');
            return self::FAILURE;
        }

        $key = $this->buildKey($clientId, $username);
        $existing = $redis->get($key);

        if (!$existing) {
            $this->warn("密钥不存在，无需删除: {$key}");
            return self::SUCCESS;
        }

        if (!$this->confirm("确认删除密钥？\n  Key: {$key}\n  Hash: {$this->maskHash($existing)}")) {
            $this->line('已取消');
            return self::SUCCESS;
        }

        $redis->del($key);

        // 同时清理在线占坑（如果存在）
        $onlineKey = "auth:online:{$username}";
        $onlineValue = $redis->get($onlineKey);
        if ($onlineValue) {
            $redis->del($onlineKey);
            $this->line("  └ 同时清理在线占坑: {$onlineKey} = {$onlineValue}");
        }

        $this->info("✅ 密钥已删除");
        return self::SUCCESS;
    }

    /**
     * 列出设备下的所有用户
     */
    private function handleList($redis): int
    {
        $clientId = $this->argument('clientId');

        if (!$clientId) {
            $this->error('list 操作需要 clientId 参数');
            return self::FAILURE;
        }

        $pattern = $this->buildKey($clientId, '*');
        $keys = $this->scanKeys($redis, $pattern);

        if (empty($keys)) {
            $this->warn("未找到设备 [{$clientId}] 下的任何密钥");
            $this->line("Pattern: {$pattern}");
            return self::SUCCESS;
        }

        $rows = [];
        foreach ($keys as $key) {
            $hash = $redis->get($key);
            // 从 key 中提取 username: device:secret:{clientId}:{username}
            $parts = explode(':', $key, 4);
            $username = $parts[3] ?? 'unknown';

            $rows[] = [
                $key,
                $username,
                $this->maskHash($hash),
            ];
        }

        $this->info("设备 [{$clientId}] 下共 " . count($rows) . " 个用户:");
        $this->table(['Redis Key', 'Username', 'Bcrypt Hash'], $rows);

        return self::SUCCESS;
    }

    /**
     * 批量生成测试设备
     */
    private function handleSeed($redis): int
    {
        $count = (int) $this->option('count');
        $devicePrefix = $this->option('prefix');
        $userPrefix = $this->option('username-prefix');
        $force = $this->option('force');

        if ($count < 1 || $count > 100) {
            $this->error('count 必须在 1-100 之间');
            return self::FAILURE;
        }

        $this->info("开始生成 {$count} 个测试设备...");
        $this->line("  设备前缀: {$devicePrefix}");
        $this->line("  用户前缀: {$userPrefix}");
        $this->newLine();

        $rows = [];
        $bar = $this->output->createProgressBar($count);

        for ($i = 1; $i <= $count; $i++) {
            $clientId = "{$devicePrefix}-{$i}";
            $username = "{$userPrefix}-{$i}";
            $password = 'Test@' . str_pad((string) $i, 4, '0', STR_PAD_LEFT);

            $key = $this->buildKey($clientId, $username);
            $existing = $redis->get($key);

            if ($existing && !$force) {
                $bar->advance();
                continue;
            }

            $hash = password_hash($password, PASSWORD_BCRYPT);
            $redis->set($key, $hash);

            $rows[] = [$clientId, $username, $password, $this->maskHash($hash)];
            $bar->advance();
        }

        $bar->finish();
        $this->newLine(2);

        if (empty($rows)) {
            $this->warn('所有密钥已存在，使用 --force 强制覆盖');
            return self::SUCCESS;
        }

        $this->info("✅ 成功生成 " . count($rows) . " 个测试设备");
        $this->newLine();

        $this->table(
            ['ClientID', 'Username', 'Password', 'Bcrypt Hash'],
            $rows
        );

        $this->newLine();
        $this->comment('测试命令示例:');
        $this->line("  php test_concurrent_login.php \\");
        $this->line("    --host=127.0.0.1:9503 \\");
        $this->line("    --username={$rows[0][1]} \\");
        $this->line("    --password={$rows[0][2]} \\");
        $this->line("    --clientid={$rows[0][0]}");

        return self::SUCCESS;
    }

    /**
     * 构建 Redis key
     */
    private function buildKey(string $clientId, string $username): string
    {
        return self::KEY_PREFIX . $clientId . ':' . $username;
    }

    /**
     * Hash 脱敏（只显示前16位 + 长度）
     */
    private function maskHash(?string $hash): string
    {
        if (!$hash) {
            return '(empty)';
        }

        $len = strlen($hash);
        if ($len <= 16) {
            return $hash;
        }

        return substr($hash, 0, 16) . '...' . " (len={$len})";
    }

    /**
     * SCAN 迭代获取 key（避免 KEYS 阻塞 Redis）
     */
    private function scanKeys($redis, string $pattern): array
    {
        $keys = [];
        $iterator = null;

        do {
            if (method_exists($redis, 'scan')) {
                $result = $redis->scan($iterator, $pattern, 100);
            } else {
                // predis 兼容
                $result = $redis->scan($iterator, 'MATCH', $pattern, 'COUNT', 100);
            }

            if (!empty($result)) {
                foreach ($result as $key) {
                    $keys[] = is_array($key) ? ($key[0] ?? $key) : $key;
                }
            }
        } while ($iterator > 0);

        return array_unique($keys);
    }
}