import os
import pandas as pd
from dotenv import load_dotenv
import oci
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Load environment variables
load_dotenv()

# OCI Configuration
user = os.getenv('user')
fingerprint = os.getenv('fingerprint')
tenancy = os.getenv('tenancy')
region = os.getenv('region')
key_file = os.getenv('key_file')
namespace = os.getenv('namespace')

# Create signer
signer = oci.signer.Signer(
    tenancy,
    user,
    fingerprint,
    key_file,
    None
)

# Create config
config = {
    "user": user,
    "fingerprint": fingerprint,
    "tenancy": tenancy,
    "region": region,
    "key_file": key_file
}

# Create Object Storage client
object_storage_client = oci.object_storage.ObjectStorageClient(config, signer=signer)

# Bucket name
bucket_name = 'eschools'

# Read CSV - assume it's named 'expired_schools - expired_schools.csv'
csv_file = 'expired_schools - expired_schools.csv'
if not os.path.exists(csv_file):
    print(f"CSV file {csv_file} not found. Please attach the CSV file.")
    exit(1)

# Read CSV and support both possible delete columns
df = pd.read_csv(csv_file)
if 'To be deleted' in df.columns:
    delete_column = 'To be deleted'
elif 'To be delete' in df.columns:
    delete_column = 'To be delete'
else:
    raise ValueError("CSV file must contain either 'To be deleted' or 'To be delete' column.")

# Filter rows where delete flag is yes and bucket_name is not null
to_delete = df[(df[delete_column].astype(str).str.lower() == 'yes') & df['bucket_name'].notna()]

if to_delete.empty:
    print('No folders found for deletion.')
    exit(0)

unique_folders = to_delete['bucket_name'].unique()
print(f'Folders to delete ({len(unique_folders)}):')
for folder in sorted(unique_folders):
    print(f'  - {folder}')

# Confirm deletion
confirm = input('Do you want to proceed with deletion? (yes/no): ')
if confirm.lower() != 'yes':
    print('Deletion cancelled.')
    exit(0)

# Thread-safe counters
deleted_count = 0
skipped_count = 0
lock = threading.Lock()

def delete_object_worker(namespace_name, bucket_name, object_name):
    """Delete a single object and return deletion status."""
    global deleted_count, skipped_count
    try:
        object_storage_client.delete_object(
            namespace_name=namespace_name,
            bucket_name=bucket_name,
            object_name=object_name
        )
        with lock:
            deleted_count += 1
        return True, object_name
    except oci.exceptions.ServiceError as e:
        if e.status == 404:
            with lock:
                skipped_count += 1
            return False, object_name
        else:
            print(f'Error deleting {object_name}: {e}')
            with lock:
                skipped_count += 1
            return False, object_name
    except Exception as e:
        print(f'Error deleting {object_name}: {e}')
        with lock:
            skipped_count += 1
        return False, object_name

# Delete folders using parallel workers
max_workers = 10  # Parallel delete threads
total_deleted = 0
total_skipped = 0

for folder in sorted(unique_folders):
    prefix = folder.rstrip('/') + '/'
    start = None
    folder_deleted = 0
    folder_skipped = 0
    
    print(f'\nProcessing folder: {folder}')
    
    # Collect all objects to delete
    all_objects = []
    while True:
        list_objects_response = object_storage_client.list_objects(
            namespace_name=namespace,
            bucket_name=bucket_name,
            prefix=prefix,
            start=start,
            limit=1000  # Batch list requests
        )
        
        objects = list_objects_response.data.objects
        if not objects:
            break
        
        all_objects.extend([obj.name for obj in objects])
        
        next_start = list_objects_response.data.next_start_with
        if not next_start:
            break
        start = next_start
    
    print(f'  Found {len(all_objects)} objects to delete')
    
    # Delete objects in parallel
    if all_objects:
        deleted_count = 0
        skipped_count = 0
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(delete_object_worker, namespace, bucket_name, obj): obj 
                for obj in all_objects
            }
            
            completed = 0
            for future in as_completed(futures):
                completed += 1
                if completed % 100 == 0:
                    print(f'  Progress: {completed}/{len(all_objects)}')
        
        total_deleted += deleted_count
        total_skipped += skipped_count
        
        # Final verification
        final_list = object_storage_client.list_objects(
            namespace_name=namespace,
            bucket_name=bucket_name,
            prefix=prefix,
            limit=1
        )
        remaining = len(final_list.data.objects)
        
        print(f'  Deleted: {deleted_count}')
        print(f'  Skipped: {skipped_count}')
        print(f'  Remaining objects: {remaining}')
        if remaining == 0:
            print(f'  ✓ {folder} is now empty or removed.')
        else:
            print(f'  ⚠ {remaining} object(s) still remain under {prefix}.')

print(f'\n=== DELETION COMPLETED ===')
print(f'Total Deleted: {total_deleted}')
print(f'Total Skipped: {total_skipped}')
print(f'Total Folders Processed: {len(unique_folders)}')
