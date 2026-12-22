<?php namespace Matth\EventStack\System\Heartbeats;

use Matth\EventStack\Common\DTO\MagicGuids;

class HeartbeatGuids extends MagicGuids
{
    //
    // ---- Component 8001:     artisan eventstack:listen:for-heartbeats
    //

    public const HEARTBEAT_LISTENER           = "01a256e1-06bd-72eb-8001-000000000000";
    public const HEARTBEAT_LISTENER_STARTING  = "01a256e1-06bd-72eb-8001-000000000001";
    public const HEARTBEAT_RESTARTING         = "01a256e1-06bd-72eb-8001-100000000002";
    public const HEARTBEAT_LISTENER_STARTED   = "01a256e1-06bd-72eb-8001-000000000003";
    public const HEARTBEAT                    = "01a256e1-06bd-72eb-8001-AE-AE-AE-AnE";
    public const HEARTBEAT_RECEIVED           = "01a256e1-06bd-72eb-8001-000000000004";
    public const HEARTBEAT_RECEIVED_NEW_DRONE = "01a256e1-06bd-72eb-8001-100000000005";

    public const SERVICE_STATUS = "01a256e1-06bd-72eb-8001-200000000000"; // for now, a subtype of heartbeat

}
