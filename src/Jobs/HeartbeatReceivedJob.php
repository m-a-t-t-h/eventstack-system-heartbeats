<?php namespace Matth\EventStack\System\Heartbeats\Jobs;

use Matth\EventStack\Models\Host;
use Matth\EventStack\DTOs\MagicGuids;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Matth\EventStack\Services\Common\RabbitMqLog;
use Matth\EventStack\System\Heartbeats\Events\HeartbeatEvent;

/**
 * Hand off heartbeat processing to a job
 *
 * Invoked through `./artisan eventstack:listen:for-heartbeats`
 */
class HeartbeatReceivedJob implements ShouldQueue
{
    use Queueable;

    public string $timestamp;
    public string $hostname;
    public string $uptime;
    public string $loadavg_1m;
    public string $ip_addr;

    public function __construct($hostname, array $stats, string $timestamp)
    {
        $this->timestamp = $timestamp;
        $this->hostname   = $hostname;
        $this->uptime     = $stats["uptime"];
        $this->loadavg_1m = $stats["loadavg_1m"];
        $this->ip_addr    = $stats["ip_addr"];
    }

    public function handle(): void
    {
        if ($hostModel = Host::where("hostname", $this->hostname)->first()) {
            $hostModel->last_seen  = date("Y-m-d H:i:s");
            $hostModel->uptime     = $this->uptime;
            $hostModel->loadavg_1m = $this->loadavg_1m;
            $hostModel->ip_addr    = $this->ip_addr;
            $hostModel->save();

            // ---- Broadcast to the UI
            //
            event(new HeartbeatEvent($hostModel, $this->timestamp));

        } else {
            RabbitMqLog::text(guid: MagicGuids::HEARTBEAT_RECEIVED_NEW_DRONE, msg: "NewDroneJoinedTheCollective: Heartbeat from {$this->hostname}");
            NewHostHeartbeatJob::dispatch($this->hostname, $this->uptime, $this->loadavg_1m, $this->ip_addr);//->onQueue("heartbeats");
        }
    }
}
