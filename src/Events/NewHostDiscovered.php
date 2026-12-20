<?php namespace Matth\EventStack\System\Heartbeats\Events;

use \Matth\EventStack\Common\Models\Host;

class NewHostDiscovered extends WebsocketMessage
{
    public Host $host;

    public function __construct(Host $host)
    {
        $this->host = $host;
    }

    public function broadcastWith(): array
    {
        return [
            'text' => "New host discovered",
            "host" => $this->host,
        ];
    }
}
