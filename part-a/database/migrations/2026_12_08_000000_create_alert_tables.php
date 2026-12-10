<?php
use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration {
    public function up(): void
    {
        Schema::create('alerts', function (Blueprint $t) {
            $t->id();
            $t->unsignedBigInteger('user_id');
            $t->string('symbol', 16);
            $t->decimal('target_price', 14, 4);
            $t->string('direction', 5);
            $t->string('status', 10)->default('active');
            $t->string('idempotency_key', 100)->nullable();
            $t->timestampTz('created_at')->useCurrent();
            $t->timestampTz('triggered_at')->nullable();
            $t->index(['symbol', 'status']);
            $t->unique(['user_id', 'idempotency_key']);
        });
        Schema::create('outbox', function (Blueprint $t) {
            $t->id();
            $t->foreignId('alert_id')->constrained()->cascadeOnDelete();
            $t->jsonb('payload');
            $t->timestampTz('processed_at')->nullable()->index();
        });
        Schema::create('notifications', function (Blueprint $t) {
            $t->id();
            $t->foreignId('alert_id')->unique()->constrained()->cascadeOnDelete();
            $t->unsignedBigInteger('user_id');
            $t->jsonb('payload');
            $t->string('status', 10)->default('pending');
            $t->bigInteger('price_ts');
            $t->timestampTz('sent_at')->nullable();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('notifications');
        Schema::dropIfExists('outbox');
        Schema::dropIfExists('alerts');
    }
};
