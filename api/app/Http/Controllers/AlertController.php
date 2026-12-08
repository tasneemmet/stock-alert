<?php
namespace App\Http\Controllers;

use App\Services\AlertCache;
use Illuminate\Database\UniqueConstraintViolationException;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;

class AlertController extends Controller
{
    public function store(Request $request, AlertCache $cache)
    {
        $data = $request->validate([
            'user_id' => 'required|integer|min:1',
            'symbol' => 'required|string|max:16',
            'target_price' => 'required|numeric|gt:0',
            'direction' => 'required|in:above,below',
        ]);
        $data['symbol'] = strtoupper($data['symbol']);
        $data['idempotency_key'] = $request->header('Idempotency-Key');
        $outbox = config('alerts.outbox');

        try {
            $alert = DB::transaction(function () use ($data, $outbox) {
                $id = DB::table('alerts')->insertGetId($data);
                $alert = ['id' => $id] + $data;
                if ($outbox) {
                    DB::table('outbox')->insert(['alert_id' => $id, 'payload' => json_encode($alert)]);
                }
                return $alert;
            });
        } catch (UniqueConstraintViolationException $e) {
            $existing = DB::table('alerts')
                ->where('user_id', $data['user_id'])
                ->where('idempotency_key', $data['idempotency_key'])
                ->first();
            abort_unless($existing, 409);
            return response()->json($existing, 200);
        }

        if (! $outbox) {
            $cache->put($alert); // naive: Redis down = 500 although the row is saved
        }

        return response()->json($alert, 201);
    }
}
