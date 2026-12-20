<?php namespace Matth\EventStack\System\Heartbeats\Commands\Listeners;

use Throwable;
use Illuminate\Console\Attributes\Signature;
use Matth\EventStack\Common\Services\EventStack;
use Matth\EventStack\Common\Services\UsesRabbitMq;
use Matth\EventStack\Common\Services\ArtisanListener;
use Matth\EventStack\Common\Services\RabbitMq\Stream;
use Matth\EventStack\System\Heartbeats\HeartbeatGuids;
use Matth\EventStack\System\QueueRunner\QueueRunnerGuids;
use Matth\EventStack\System\Heartbeats\Jobs\HeartbeatReceivedJob;
use Matth\EventStack\Common\Exceptions\InvalidPlacementException;

/**
 * Listen for HEARTBEAT guids on s-eventstack-logs and generate a corresponding HeartbeatReceveivedJob
 */
#[Signature('eventstack:listen:for-heartbeats {--stream=s-eventstack-logs}')]
class ListenForHeartbeats extends ArtisanListener
{
    use UsesRabbitMq;

//  public const LOOP_TIMEOUT = \Matth\EventStack\Common\Services\EventStack::LOOP_INTERVAL;
    public const LOOP_TIMEOUT = 45;

    public const SERVICE_GUID = QueueRunnerGuids::SERVICE_GUID;
    public string $service_name = "heartbeats";
    //
    public string $hostname;
    public string $stream;
    public Stream $source;

    public function handle()
    {
        $hostname = trim(`hostname`);
        EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER_STARTING, $this->service_name, "starting", $hostname);
        try {
            $this->hostname = EventStack::hostname();
            $this->stream   = $this->option("stream");
            $this->source   = new Stream($this->stream);
            EventStack::logServiceStartup(self::SERVICE_GUID, $this->service_name, EventStack::SERVICESTARTUP, hostname: $hostname);
            $this->eventloop();
        }

        catch (InvalidPlacementException $e) {
            EventStack::logPlacementRejected(HeartbeatGuids::HEARTBEAT, $this->service_name, $this->hostname);
            $continue = FALSE;
        }

        catch (Throwable $e) {
            $this->warn($e->getMessage() . " in " . $e->getFile() . ":" . $e->getLine());
            EventStack::logServiceStartupFailure(self::SERVICE_GUID, $this->service_name, $e, hostname: $hostname);
        }
    }

    private function eventloop()
    {
        $invocation_id = 0;

        $this->info("Listening for messages on stream {$this->stream}");
        $hostname = $this->hostname;

        while (1) {
            $ts = microtime(true);

            $this->assertThat($this->service_name, self::SERVICE_GUID)->CanRunOn($hostname);
            EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER_STARTED, $this->service_name, "started", $hostname);
            print date("H:i:s") . " " . $this->service_name . " starting pid [" . posix_getpid() . "]\n";

            $this->source->listen(function ($payload, $headers) use ($hostname) {
                if (array_key_exists("guid", $headers) && $headers["guid"] === HeartbeatGuids::HEARTBEAT) {
                    HeartbeatReceivedJob::dispatch($hostname, $payload, $headers["timestamp_str"]);//->onQueue("heartbeats");
                }
            }, timeout: 5, invocation_id: ++$invocation_id);

            EventStack::logServiceStartup(\Matth\EventStack\System\Heartbeats\HeartbeatGuids::HEARTBEAT_RESTARTING, $this->service_name, "restarting", $hostname);

            print "Loop completed after " . (microtime(true) - $ts) . "s\n";
        }
    }
}
