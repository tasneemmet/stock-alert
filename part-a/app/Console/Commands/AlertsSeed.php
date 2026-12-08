<?php
namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;

class AlertsSeed extends Command
{
    protected $signature = 'alerts:seed {symbol=AAPL} {count=1000}';
    protected $description = 'Create test alerts, then warm up Redis';

    public function handle(): void
    {
        $symbol = strtoupper($this->argument('symbol'));
        foreach (array_chunk(range(1, (int) $this->argument('count')), 1000) as $chunk) {
            DB::table('alerts')->insert(array_map(fn ($i) => [
                'user_id' => $i,
                'symbol' => $symbol,
                'target_price' => random_int(10000, 30000) / 100,
                'direction' => $i % 2 ? 'above' : 'below',
            ], $chunk));
        }
        $this->call('alerts:warmup');
    }
}
