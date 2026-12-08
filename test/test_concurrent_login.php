<?php
declare(strict_types=1);

/**
 * EdgeAuth 并发登录互斥测试（Swow 协程版 · Buffer recv 修正）
 *
 * 用法：
 *   php extensions/edge/test/test_concurrent_login.php
 *   php extensions/edge/test/test_concurrent_login.php --username=test-user-1 --password='Test@0001' --workers=5
 */

if (!class_exists('Swow\Coroutine')) {
    fwrite(STDERR, "错误：需要 Swow 环境\n");
    fwrite(STDERR, "  请确认 Swow 扩展已加载\n");
    exit(1);
}

// ---------- 常量定义（与 server.php 保持一致）----------
if (!defined('REDIS_HOST'))      { define('REDIS_HOST', '127.0.0.1'); }
if (!defined('REDIS_PORT'))      { define('REDIS_PORT', 16379); }
if (!defined('REDIS_PASSWORD'))  { define('REDIS_PASSWORD', 'uApDVQD7'); }
if (!defined('REDIS_DB'))        { define('REDIS_DB', 2); }
if (!defined('REDIS_POOL_SIZE')) { define('REDIS_POOL_SIZE', 512); }
if (!defined('MAX_CONCURRENCY')) { define('MAX_CONCURRENCY', 20000); }
if (!defined('LOCAL_CACHE_TTL')) { define('LOCAL_CACHE_TTL', 60); }

require_once __DIR__ . '/../bin/helper.php';

use Swow\Buffer;
use Swow\Channel;
use Swow\Coroutine;
use Swow\Socket;

// ---------- 参数解析 ----------
$opts = [];
foreach ($argv as $arg) {
    if (str_starts_with($arg, '--')) {
        $arg = substr($arg, 2);
        if (str_contains($arg, '=')) {
            [$k, $v] = explode('=', $arg, 2);
            $opts[$k] = $v;
        } else {
            $opts[$arg] = true;
        }
    }
}

$host      = $opts['host']      ?? '127.0.0.1';
$port      = (int) ($opts['port'] ?? 9503);
$username  = $opts['username']  ?? 'test_user';
$password  = $opts['password']  ?? 'test_pass';
$clientId1 = $opts['clientid']  ?? 'device-A';
$clientId2 = $clientId1 . '-2';
$workers   = max(1, (int) ($opts['workers'] ?? 2));
$delayUs   = max(0, (int) ($opts['delay-us'] ?? 100000));
$path      = '/admin-api/extension/edge/auth';

echo "========================================\n";
echo " EdgeAuth 并发登录互斥测试\n";
echo "========================================\n";
echo " Target:   http://{$host}:{$port}{$path}\n";
echo " Username: {$username}\n";
echo " Device A: {$clientId1}\n";
echo " Device B: {$clientId2}\n";
echo " Workers:  {$workers}\n";
echo " Delay:    " . ($delayUs / 1000) . "ms\n";
echo "========================================\n\n";

// ---------- Redis 就绪检查 ----------
$redisAvailable = false;
try {
    redisPoolInit(REDIS_POOL_SIZE, REDIS_DB);
    $st = redisPoolStats();
    echo "[Redis] 连接池就绪: free={$st['free']}/{$st['total']}\n\n";
    $redisAvailable = true;
} catch (Throwable $e) {
    echo "[WARN] Redis 不可用: {$e->getMessage()}，跳过 Redis 直查\n\n";
}

// ---------- HTTP 认证请求（Swow Socket + Buffer 正确写法） ----------
function httpAuth(string $host, int $port, string $path, string $clientId, string $username, string $password): array
{
    $body = http_build_query([
        'clientid' => $clientId,
        'username' => $username,
        'password' => $password,
    ]);

    $req = "POST {$path} HTTP/1.1\r\n"
        . "Host: {$host}:{$port}\r\n"
        . "Content-Type: application/x-www-form-urlencoded\r\n"
        . "Accept: application/json\r\n"
        . "Content-Length: " . strlen($body) . "\r\n"
        . "Connection: close\r\n"
        . "\r\n"
        . $body;

    $ch = new Channel(1);

    Coroutine::run(static function () use ($host, $port, $req, $ch): void {
        $start = microtime(true);
        $sock = null;
        try {
            $sock = new Socket(Socket::TYPE_TCP);
            $sock->connect($host, $port, 3);
            $sock->send($req);

            $buffer = new Buffer(8192);
            $raw = '';

            while (true) {
                // Swow\Socket::recv(Buffer $buffer, int $offset = 0, ?int $timeout = null): int
                $n = $sock->recv($buffer, 0, 2000);
                if ($n <= 0) {
                    break;
                }
                $raw .= $buffer->read(0, $n);

                // 按 Content-Length 判断是否收完
                if (preg_match('/content-length:\s*(\d+)/i', $raw, $m)) {
                    $len = (int) $m[1];
                    $headEnd = strpos($raw, "\r\n\r\n");
                    if ($headEnd !== false && strlen($raw) >= $headEnd + 4 + $len) {
                        break;
                    }
                }

                // 兜底：header 结束且 body 已收全
                if (str_contains($raw, "\r\n\r\n")) {
                    $parts = explode("\r\n\r\n", $raw, 2);
                    $head = $parts[0];
                    $bodyStr = $parts[1] ?? '';
                    if (preg_match('/content-length:\s*(\d+)/i', $head, $m)) {
                        if (strlen($bodyStr) >= (int) $m[1]) {
                            break;
                        }
                    } else {
                        // 无 Content-Length，收到即止
                        break;
                    }
                }
            }

            $status = 0;
            if (preg_match('#HTTP/1\.[01] (\d+)#i', $raw, $sm)) {
                $status = (int) $sm[1];
            }

            $bodyStr = '';
            if (str_contains($raw, "\r\n\r\n")) {
                $bodyStr = substr($raw, strpos($raw, "\r\n\r\n") + 4);
            }

            $data = json_decode($bodyStr, true) ?? [];
            $reason = $data['reason'] ?? $data['detail'] ?? 'unknown';

            $ch->push([
                'status' => $status,
                'reason' => $reason,
                'response' => $data,
                'elapsed_ms' => round((microtime(true) - $start) * 1000, 2),
            ]);
        } catch (Throwable $e) {
            $ch->push([
                'status' => 0,
                'reason' => 'connection_failed',
                'response' => ['error' => $e->getMessage()],
                'elapsed_ms' => round((microtime(true) - $start) * 1000, 2),
            ]);
        } finally {
            if ($sock !== null) {
                try { $sock->close(); } catch (Throwable) {}
            }
        }
    });

    return $ch->pop();
}

// ---------- 测试 1：顺序登录 ----------
echo "【测试 1】顺序登录：Device A 先登录，Device B 再登录\n";
echo str_repeat('-', 55) . "\n";

if ($redisAvailable) {
    redisDel('auth:online:' . $username);
    echo "[Redis] 清理占坑\n";
}

$r1 = httpAuth($host, $port, $path, $clientId1, $username, $password);
printf(" Device A: HTTP %d | reason=%-20s | %6.2fms\n", $r1['status'], $r1['reason'], $r1['elapsed_ms']);

if ($delayUs > 0) {
    usleep($delayUs);
}

$r2 = httpAuth($host, $port, $path, $clientId2, $username, $password);
printf(" Device B: HTTP %d | reason=%-20s | %6.2fms\n", $r2['status'], $r2['reason'], $r2['elapsed_ms']);

if ($redisAvailable) {
    $online = redisGet('auth:online:' . $username);
    echo "\n[Redis] auth:online:{$username} = " . ($online ?: '(empty)') . "\n";
    echo "[断言] 占坑值 = '{$clientId1}': " . ($online === $clientId1 ? '✅ PASS' : '❌ FAIL') . "\n";
}

$pass1 = $r1['status'] === 200 && ($r1['response']['result'] ?? '') === 'allow';
$pass2 = $r2['status'] === 401 && ($r2['response']['reason'] ?? '') === 'already_logged_in';
echo "\n[断言] A=allow / B=deny: " . ($pass1 && $pass2 ? '✅ PASS' : '❌ FAIL') . "\n\n";

// ---------- 测试 2：协程并发登录 ----------
echo "【测试 2】协程并发：{$workers} 个并发请求同时登录\n";
echo str_repeat('-', 55) . "\n";

if ($redisAvailable) {
    redisDel('auth:online:' . $username);
}

$results = [];
$ch = new Channel($workers);

for ($i = 1; $i <= $workers; $i++) {
    $cid = "concurrent-device-{$i}";
    Coroutine::run(static function () use ($host, $port, $path, $cid, $username, $password, &$results, $ch): void {
        try {
            $r = httpAuth($host, $port, $path, $cid, $username, $password);
            $r['clientid'] = $cid;
            $results[] = $r;
        } finally {
            $ch->push(true);
        }
    });
}

for ($i = 0; $i < $workers; $i++) {
    $ch->pop();
}

$allowCount = 0;
$denyCount = 0;
$conflictCount = 0;

foreach ($results as $r) {
    if (($r['response']['result'] ?? '') === 'allow') {
        $allowCount++;
    } else {
        $denyCount++;
        if (($r['response']['reason'] ?? '') === 'already_logged_in') {
            $conflictCount++;
        }
    }
}

echo " 总请求: {$workers} | allow: {$allowCount} | deny: {$denyCount} | conflict: {$conflictCount}\n\n";
echo "[断言] 只有 1 个 allow:  " . ($allowCount === 1 ? '✅ PASS' : '❌ FAIL') . "\n";
echo "[断言] 其余全部被拒绝: " . ($denyCount === $workers - 1 ? '✅ PASS' : '❌ FAIL') . "\n\n";

if ($redisAvailable) {
    $online = redisGet('auth:online:' . $username);
    echo "[Redis] 最终占坑: " . ($online ?: '(empty)') . "\n\n";
}

// ---------- 测试 3：同一设备重连 ----------
echo "【测试 3】同一设备重连（刷新 TTL，不误杀）\n";
echo str_repeat('-', 55) . "\n";

$ra = httpAuth($host, $port, $path, $clientId1, $username, $password);
printf(" 首次: HTTP %d | %s\n", $ra['status'], json_encode($ra['response'], JSON_UNESCAPED_SLASHES));

$ra2 = httpAuth($host, $port, $path, $clientId1, $username, $password);
printf(" 重连: HTTP %d | %s\n", $ra2['status'], json_encode($ra2['response'], JSON_UNESCAPED_SLASHES));

$pass3 = $ra['status'] === 200 && $ra2['status'] === 200
    && ($ra['response']['result'] ?? '') === 'allow'
    && ($ra2['response']['result'] ?? '') === 'allow';
echo "\n[断言] 两次都 allow: " . ($pass3 ? '✅ PASS' : '❌ FAIL') . "\n\n";

// ---------- 测试 4：释放后重新登录 ----------
echo "【测试 4】释放占坑后，新设备可登录\n";
echo str_repeat('-', 55) . "\n";

if ($redisAvailable) {
    redisDel('auth:online:' . $username);
    echo "[Redis] 手动释放占坑\n";
}

$r3 = httpAuth($host, $port, $path, $clientId2, $username, $password);
printf(" Device B: HTTP %d | %s\n", $r3['status'], json_encode($r3['response'], JSON_UNESCAPED_SLASHES));

$pass4 = $r3['status'] === 200 && ($r3['response']['result'] ?? '') === 'allow';
echo "\n[断言] 释放后 allow: " . ($pass4 ? '✅ PASS' : '❌ FAIL') . "\n\n";

// ---------- 清理 ----------
if ($redisAvailable) {
    redisDel('auth:online:' . $username);
}

echo "========================================\n";
echo " 测试完成\n";
echo "========================================\n";