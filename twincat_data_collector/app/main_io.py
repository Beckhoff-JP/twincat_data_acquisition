import logging
from task_factory import ADSEventWatchTaskManager
from ads_communication import AdsPortConnection
from iotdb_utils import IoTDBClientSession
from plc_data_types import job_event_structure, axis_to_plc_structure
from error_handler import AdsConnectionError, IoTDBConnectionError
import pyads
import os


ams_net_id = os.getenv('TARGET_AMSID', default='5.101.133.144.1.1')
router = os.getenv('ROUTER_ADDRESS', default='127.0.0.1')

try:
    plc_connector = AdsPortConnection(ams_net_id=ams_net_id,
                                ads_port=851)
    io_connector = AdsPortConnection(ams_net_id='5.101.133.144.1.1',
                                ads_port=27905)

    iotdb_session_manager = IoTDBClientSession(host=os.getenv('IOTDB_HOST', default='127.0.0.1'))




    ADSEventWatchTaskManager.create_event_task(
        ads_port_connection=io_connector,
        iotdb_session=iotdb_session_manager,
        twincat_datatype=pyads.PLCTYPE_UINT,
        twincat_symbol="Term 7 (EL5101).ENC Status compact.Status",
        storage_group_name="root.demo1.ethercat.term7_EL5101",
        time_series_name='Status',
        chunk_size=1000,
        cycle_time=0,
        max_delay=1000,
        fixed_period=False
    )


    ADSEventWatchTaskManager.create_event_task(
        ads_port_connection=io_connector,
        iotdb_session=iotdb_session_manager,
        twincat_datatype=pyads.PLCTYPE_ULINT,
        twincat_symbol="Term 7 (EL5101).ENC Timest_.Timestamp",
        storage_group_name="root.demo1.ethercat.term7_EL5101",
        time_series_name='Timestamp',
        chunk_size=10000,
        cycle_time=1,
        max_delay=1000,
        fixed_period=True
    )


except AdsConnectionError as e:
    logging.info(e)
    exit(1)

except IoTDBConnectionError as e:
    logging.info(e)
    exit(1)

ADSEventWatchTaskManager.task_run()

