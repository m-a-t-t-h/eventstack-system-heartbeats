<?php namespace Matth\EventStack\System\Heartbeats\Commands\Listeners;

use Throwable;
use Illuminate\Support\Facades\Log;
use Illuminate\Console\Attributes\Signature;
use Matth\EventStack\Common\Services\EventStack;
use Matth\EventStack\Common\Services\UsesRabbitMq;
use Matth\EventStack\Common\Services\ArtisanListener;
use Matth\EventStack\Common\Services\RabbitMq\Stream;
use Matth\EventStack\System\Heartbeats\HeartbeatGuids;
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

    public const SERVICE_GUID = HeartbeatGuids::HEARTBEAT_LISTENER;
    public string $service_name = "heartbeats";
    //
    public string $hostname;
    public string $stream;
    public Stream $source;

    public function handle()
    {
        EventStack::redirectLogging($this->service_name, function () {
            $hostname = trim(`hostname`);
            EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER_STARTING, $this->service_name, EventStack::SERVICESTARTUP_INIT, $hostname);

            try {
                $this->hostname = EventStack::hostname();
                $this->stream   = $this->option("stream");
                $this->source   = new Stream($this->stream);
                // this is done in the event loop to avoid duplicate logging
                //EventStack::logServiceStartup(self::SERVICE_GUID, $this->service_name, EventStack::SERVICESTARTUP, hostname: $hostname);
                $this->eventloop();
            }

            catch (InvalidPlacementException $e) {
                EventStack::logPlacementRejected(HeartbeatGuids::HEARTBEAT, $this->service_name, $this->hostname);
            }

            catch (Throwable $e) {
                $this->warn($e->getMessage() . " in " . $e->getFile() . ":" . $e->getLine());
                EventStack::logServiceStartupFailure(self::SERVICE_GUID, $this->service_name, $e, hostname: $hostname);
            }
        });
    }

    private function eventloop()
    {
        $shutdownRequested = FALSE;
        $invocation_id     = 0;
        $this->info("Listening for messages on stream {$this->stream}");
        $hostname = $this->hostname;

        $handleShutdown = function (int $signal) use (&$shutdownRequested, $hostname): void {
            $shutdownRequested = TRUE;
            print "SHUTTING DOWN\n";
            EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER, $this->service_name, "ShuttingDown", $hostname);
        };

        pcntl_async_signals(TRUE);
        pcntl_signal(SIGINT, $handleShutdown);
        pcntl_signal(SIGTERM, $handleShutdown);

        while (!$shutdownRequested) {
            $ts = microtime(TRUE);

            $this->assertThat($this->service_name, self::SERVICE_GUID)->CanRunOn($hostname);
            EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER_STARTED, $this->service_name, "started", $hostname);
            print date("H:i:s") . " " . $this->service_name . " starting pid [" . posix_getpid() . "]\n";

            $this->source->listen(function ($payload, $headers) use ($hostname) {
                if (array_key_exists("guid", $headers) && $headers["guid"] === HeartbeatGuids::HEARTBEAT) {
                    Log::info("Dispatching HeartbeatReceivedJob for heartbeat from " . $headers["hostname"]);
                    HeartbeatReceivedJob::dispatch($headers["hostname"], $payload, $headers["timestamp_str"]);//->onQueue("heartbeats");
                }
            }, timeout: 5, invocation_id: ++$invocation_id);

            EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_RESTARTING, $this->service_name, EventStack::STATUS_RELOADING, $hostname);

            print "Loop completed after " . (microtime(TRUE) - $ts) . "s\n";
        }

        EventStack::logServiceStartup(HeartbeatGuids::HEARTBEAT_LISTENER, $this->service_name, "ShutDown", $hostname);
    }

    public function init() {}

    public function onMessage(array $headers, mixed $payload, string $hostname) {}
}
