<?php namespace Matth\EventStack\System\Heartbeats\Commands;

use Illuminate\Console\Command;

class GenerateHeartbeatCommand extends Command {

    protected $signature = "eventstack:heartbeat:generate";

    public function handle() {
        \Matth\EventStack\Common\Jobs\GenerateHeartbeatJob::dispatch();
    }
}
