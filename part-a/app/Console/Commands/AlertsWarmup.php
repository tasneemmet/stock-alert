<?php
namespace App\Console\Commands;

use App\Services\AlertCache;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;

class AlertsWarmup extends Command
{
    protected $signature = 'alerts:warmup';
    protected $description = 'Load active alerts from Postgres into Redis';

    public function handle(AlertCache $cache): void
    {
        $n = 0;
        DB::table('alerts')->where('status', 'active')->chunkById(1000, function ($rows) use ($cache, &$n) {
            foreach ($rows as $row) {
                $cache->put((array) $row);
                $n++;
            }
        });
        $this->info("Loaded $n alerts");
    }
}
