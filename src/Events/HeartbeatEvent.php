<?php namespace Matth\EventStack\System\Heartbeats\Events;

use Matth\EventStack\Common\Models\Host;
use Matth\EventStack\System\Heartbeats\HeartbeatGuids;

class HeartbeatEvent extends WebsocketMessage
{
    public Host  $host;
    public array $headers;

    public function __construct(array $headers, Host $host)
    {
        $this->headers = $headers;
        $this->host    = $host;
    }

    public function broadcastWith(): array
    {
        return [
            "hostname" => $this->hostname,
            "payload"  => $this->host,
            "headers"  => $this->headers,
            "job_guid" => HeartbeatGuids::HEARTBEAT
        ];
    }

}
