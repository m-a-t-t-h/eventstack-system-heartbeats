<?php namespace Matth\EventStack\System\Heartbeats\Jobs;

use App\Models\Host;
use App\Events\NewHostDiscovered;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Matth\EventStack\Services\Common\RabbitMqLog;
use Matth\EventStack\Services\Common\UsesRabbitMq;
use Matth\EventStack\Services\Common\RabbitMq\RabbitMQ;

class NewHostHeartbeatJob implements ShouldQueue
{
    use Queueable;
    use UsesRabbitMq;

    public string $hostname;
    public string $loadavg;
    public string $uptime;
    public string $ip_addr;

    public function __construct(string $hostname, string $uptime, string $loadavg, string $ip_addr)
    {
        $this->hostname = $hostname;
        $this->uptime   = $uptime;
        $this->loadavg  = $loadavg;
        $this->ip_addr  = $ip_addr;
    }

    public function handle(): void
    {
        RabbitMqLog::text(1, "**** NewHostHeartbeatJob running on [" . trim(`hostname`) . "]  drone host [{$this->hostname}]  [{$this->ip_addr}]");

        $now = date("Y-m-d H:i:s");

        try {
            $host = Host::create(["hostname" => $this->hostname, "last_seen" => $now, "first_seen" => $now, "uptime" => $this->uptime, "loadavg_1m" => $this->loadavg, "ip_addr" => $this->ip_addr]);

            // ---- Dispatch the job for the drone node to update its package list
            //
            RabbitMqLog::text(1, "**** NewHostHeartbeatJob sending report command to [{$this->hostname}]");
            $guid = RabbitMQ::generateGuid();
            self::sendRabbitMqEvent([
                'target'  => $this->hostname,
                'command' => 'report',
                'guid'    => $guid,
                'params'  => [
                    "service" => "aptpackages",
                ],
            ], 'x-eventstack-command-requests', 'sdfsd', ["guid" => $guid, "target" => $this->hostname]);

            // ---- Send the notification to the frontend
            //
            event(new NewHostDiscovered($host));
        }
        catch (\Throwable $e) {
            RabbitMqLog::text(1, "**** NewHostHeartbeatJob ERROR: " . $e->getMessage() . " in " . $e->getFile() . ":" . $e->getLine());

            \Log::debug("ERROR: " . $e->getMessage());
        }
    }
}
