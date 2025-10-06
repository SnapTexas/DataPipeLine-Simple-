from fastapi import FastAPI,HTTPException
from fastapi.responses import PlainTextResponse
import paho.mqtt.client as mqtt
from contextlib import asynccontextmanager
import os
from dotenv import load_dotenv,find_dotenv

import httpx
import asyncio
import uuid

loop=None

msg_queue=asyncio.Queue()

path=find_dotenv()
load_dotenv(path)

supabase_url=os.getenv("supabase_host_restapi_url")
supabase_key=os.getenv("supabase_anon_key")
mqtt_sub_topic=os.getenv("bridge_server_mqtt_topic")
connection_str=os.getenv("connection_str")
mqtt_port=int(os.getenv("mqtt_port"))
mqtt_connection_max_waitingtime=60



def mqtt_connection_established(client, userdata, flags, reasonCode, properties):
    if reasonCode==0: 
        print("Mqtt Connection Established")
        client.subscribe(mqtt_sub_topic)
    else:
        print("connection failed",reasonCode)

def send_mqtt_data_to_db(client,userdata,msg):
    print("data comming")

    data=msg.payload.decode()
    print(data)
    loop.call_soon_threadsafe(msg_queue.put_nowait, data)


async def put_data_into_supabase(url, key):
     
        headers = {
                "apikey": key,
                "Authorization": f"Bearer {key}",
                "Content-Type": "application/json",
                "Prefer": "resolution=merge-duplicates"
            }
        
        
        async with httpx.AsyncClient(timeout=10) as client:
            while True:
                
                    try:    
                        unique_id=uuid.uuid4()
                        data=await msg_queue.get()
                        payload = {
                            "key": f"bin_data{unique_id}",
                            "value": data
                        }
                        print("Posting data")
                        response = await client.post(url, json=payload, headers=headers)
                        print("Posted data")
                        print("Status:", response.status_code)
                        if response.status_code not in [200, 201]:
                            print("Error:", response.text)
                            raise HTTPException(status_code=500,detail="Something Went Wrong")

                    except Exception as e:  
                        print("Supabase error:", str(e))
                        await asyncio.sleep(1)
                        continue
                    finally:
                        print("data Sent")
                        
            

@asynccontextmanager    
async def lifespan(app:FastAPI):
    global supabase_url,supabase_key,loop
    loop=asyncio.get_event_loop()
    mqtt_client=mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    
    mqtt_client.connect_async(connection_str,port=mqtt_port,keepalive=mqtt_connection_max_waitingtime)
    
    mqtt_client.on_connect=mqtt_connection_established

    mqtt_client.subscribe(mqtt_sub_topic)

    mqtt_client.on_message=send_mqtt_data_to_db

    mqtt_client.loop_start()

    worker_task=asyncio.create_task(put_data_into_supabase(supabase_url,supabase_key))
    try:
        yield
    finally:
        mqtt_client.loop_stop()
        worker_task.cancel()
        await asyncio.sleep(0.1)



    

app=FastAPI(lifespan=lifespan)






@app.api_route("/",methods=["GET","HEAD"],response_class=PlainTextResponse)
def home():
    return "Hello From Server..."
