from temporalio import activity
import aiofiles
import json

@activity.defn
async def read_json(file_path: str):
    activity.logger.info(f"Read file: {file_path}")

    async with aiofiles.open(file_path, mode="r") as f:
        data = await f.read()
        data = json.load(data)
    
    activity.logger.info("Success read file")
    return data