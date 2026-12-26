<?php namespace Matth\EventStack\System\Heartbeats\Commands\Listeners;

use Matth\EventStack\Common\Services\EventStack;
use Matth\EventStack\Common\Services\UsesRabbitMq;
use Matth\EventStack\Common\Services\ArtisanListener;
use Matth\EventStack\Common\Services\RabbitMq\Stream;
use Matth\EventStack\System\Heartbeats\HeartbeatGuids;
use Matth\EventStack\System\Heartbeats\Jobs\HeartbeatReceivedJob;

/**
 * Listen for HEARTBEAT guids on s-eventstack-logs and generate a corresponding HeartbeatReceveivedJob
 */
class ListenHeartbeats extends ArtisanListener
{
    use UsesRabbitMq;

    protected $signature = "eventstack:listen:heartbeats {--stream=s-eventstack-logs} {--timeout=20}";
    //
    public const SERVICE_GUID = HeartbeatGuids::HEARTBEAT_LISTENER;
    public string $service_name = "heartbeat-listener";
    //
    public string $hostname;
    public string $stream;
    public Stream $source;

    public function init()
    {
        $this->hostname = EventStack::hostname();
        $this->stream   = $this->option("stream");
        $this->source   = new Stream($this->stream);
    }

    protected function onLoopRestart(): bool
    {
        self::printpid("{$this->service_name} running for {$this->listen_timeout}s");

        return FALSE;
    }

    public function onMessage(array $headers, mixed $payload, string $hostname)
    {
        if (array_key_exists("guid", $headers) && $headers["guid"] === HeartbeatGuids::HEARTBEAT) {
            HeartbeatReceivedJob::dispatch($headers["hostname"], $payload, $headers["timestamp_str"]);//->onQueue("heartbeats");
        }
    }
}
