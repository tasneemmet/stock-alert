<?php
return [
    'match_mode' => env('MATCH_MODE', 'hash'),   // hash | zset
    'outbox' => env('ALERTS_OUTBOX', false),     // false = naive (T1)
];
