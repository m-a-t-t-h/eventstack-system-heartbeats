<?php namespace Matth\EventStack\System\Heartbeats\Events;

use Matth\EventStack\Common\Models\Host;

class HeartbeatEvent extends WebsocketMessage
{
    public Host   $host;
    public string $timestamp;

    public function __construct(Host $host, string $timestamp)
    {
        $this->host      = $host;
        $this->timestamp = $timestamp;
    }

    public function broadcastWith(): array
    {
        return [
            'text'      => "Heartbeat from " . $this->host,
            "host"      => $this->host,
            "timestamp" => $this->timestamp,
        ];
    }

}
