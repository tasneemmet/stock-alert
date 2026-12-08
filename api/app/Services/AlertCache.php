<?php
namespace App\Services;

use Illuminate\Support\Facades\Redis;

class AlertCache
{
    /** Safe to repeat: HSET and ZADD overwrite the same member. */
    public function put(array $a): void
    {
        Redis::hset("alert:{$a['id']}", 'user_id', $a['user_id']);

        if (config('alerts.match_mode') === 'zset') {
            Redis::zadd("alerts:{$a['symbol']}:{$a['direction']}", [(string) $a['id'] => (float) $a['target_price']]);
            return;
        }

        Redis::hset("alerts:hash:{$a['symbol']}", (string) $a['id'], json_encode([
            'target_price' => (float) $a['target_price'],
            'direction' => $a['direction'],
            'user_id' => (int) $a['user_id'],
        ]));
    }
}
