<?php
namespace App\Console\Commands;

use App\Services\AlertCache;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;

class OutboxWork extends Command
{
    protected $signature = 'outbox:work {--batch=100}';
    protected $description = 'Move outbox rows to Redis';

    public function handle(AlertCache $cache): void
    {
        while (true) {
            try {
                $count = DB::transaction(function () use ($cache) {
                    $rows = DB::table('outbox')->whereNull('processed_at')->orderBy('id')
                        ->limit((int) $this->option('batch'))
                        ->lock('FOR UPDATE SKIP LOCKED')->get();

                    foreach ($rows as $row) {
                        $alert = json_decode($row->payload, true);
                        if (DB::table('alerts')->where('id', $alert['id'])->where('status', 'active')->exists()) {
                            $cache->put($alert);
                        }
                        DB::table('outbox')->where('id', $row->id)->update(['processed_at' => now()]);
                    }
                    return $rows->count();
                });
                if ($count === 0) {
                    usleep(200_000);
                }
            } catch (\Throwable $e) {
                $this->error('Retrying: '.$e->getMessage());
                Redis::purge();
                sleep(1);
            }
        }
    }
}
