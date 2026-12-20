<?php namespace Matth\EventStack\System\Heartbeats;

use Illuminate\Support\ServiceProvider;
use Matth\EventStack\System\Heartbeats\Commands\Listeners\ListenForHeartbeats;
use Matth\EventStack\System\Heartbeats\Commands\GenerateHeartbeatCommand;

class HeartbeatProvider extends ServiceProvider
{
    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->commands([
                GenerateHeartbeatCommand::class,
                ListenForHeartbeats::class,
            ]);
        }
    }
}
