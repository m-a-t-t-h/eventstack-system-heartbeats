<?php namespace Matth\EventStack\System\Heartbeats\Jobs;

use Matth\EventStack\Common\Models\Host;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Matth\EventStack\Common\DTO\HeartbeatDTO;
use Matth\EventStack\Common\Services\RabbitMqLog;
use Matth\EventStack\System\Heartbeats\Events\HeartbeatEvent;

/**
 * Hand off heartbeat processing to a job
 *
 * Invoked through `./artisan eventstack:listen:for-heartbeats`
 */
class HeartbeatReceivedJob implements ShouldQueue
{
    use Queueable;

    public HeartbeatDTO $dto;
    public string       $hostname;
    public string       $timestamp;
    public array        $headers;

    public function __construct(array $headers, array $stats)
    {
        $this->dto = new HeartbeatDTO();
        $this->headers = $headers;

        // ---- Guard against empty packets, being generated from ... somewhere
        //
        if ("{}" === json_encode($this->dto)) return;

        $this->timestamp       = $headers["timestamp"];
        $this->hostname        = $headers["hostname"];
        $this->dto->uptime_str = $stats["uptime_str"] ?? "";
        $this->dto->uptime_raw = $stats["uptime_raw"] ?? -1;
        $this->dto->load_1m    = $stats["load_1m"];
        $this->dto->load_5m    = $stats["load_5m"];
        $this->dto->load_15m   = $stats["load_15m"];
        $this->dto->mem_total  = $stats["mem_total"];
        $this->dto->mem_free   = $stats["mem_free"];
        $this->dto->ip_addr    = $stats["ip_addr"];
        $this->dto->last_seen  = $headers["timestamp"];
    }

    public function handle(): void
    {
        if (!isset($this->hostname)) return;

        if ($hostModel = Host::where("hostname", $this->hostname)->first()) {

            // ---- Heartbeat from an existing drone
            //
            $hostModel->last_seen  = date("Y-m-d H:i:s");
            $hostModel->uptime_raw = $this->dto->uptime_raw;
            $hostModel->uptime_str = $this->dto->uptime_str;
            $hostModel->load_1m    = $this->dto->load_1m;
            $hostModel->load_5m    = $this->dto->load_5m;
            $hostModel->load_15m   = $this->dto->load_15m;
            $hostModel->mem_total  = $this->dto->mem_total;
            $hostModel->mem_free   = $this->dto->mem_free;
            $hostModel->ip_addr    = $this->dto->ip_addr;
            $hostModel->save();

            // ---- Broadcast to the UI
            //
            event(new HeartbeatEvent($this->headers, $hostModel));

        } else {
            // ---- Heartbeat from a new drone
            //
            NewHostDiscoveredJob::dispatch($this->hostname, $this->timestamp, $this->dto);
        }
    }
}
