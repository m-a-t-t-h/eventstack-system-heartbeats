<?php namespace Matth\EventStack\System\Heartbeats\Commands;

use Illuminate\Console\Command;
use Matth\EventStack\System\Heartbeats\Jobs\GenerateHeartbeatPulse;

class GenerateHeartbeatCommand extends Command {

    protected $signature = "eventstack:heartbeat:generate";

    public function handle() {
        GenerateHeartbeatPulse::dispatch();
    }
}
