import os
import pandas as pd
from dotenv import load_dotenv
import oci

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

print('Folders to delete:')
for folder in to_delete['bucket_name'].unique():
    print(f'- {folder}')

# Confirm deletion
confirm = input('Do you want to proceed with deletion? (yes/no): ')
if confirm.lower() != 'yes':
    print('Deletion cancelled.')
    exit(0)

# Delete folders
for folder in to_delete['bucket_name'].unique():
    prefix = folder.rstrip('/') + '/'
    start = None
    deleted_count = 0
    skipped_count = 0

    while True:
        list_objects_response = object_storage_client.list_objects(
            namespace_name=namespace,
            bucket_name=bucket_name,
            prefix=prefix,
            start=start
        )

        objects = list_objects_response.data.objects
        if not objects:
            break

        for obj in objects:
            object_name = obj.name
            try:
                object_storage_client.delete_object(
                    namespace_name=namespace,
                    bucket_name=bucket_name,
                    object_name=object_name
                )
                deleted_count += 1
                print(f'Deleted: {object_name}')
            except oci.exceptions.ServiceError as e:
                if e.status == 404:
                    skipped_count += 1
                    print(f'Skipped missing object: {object_name}')
                else:
                    print(f'Error deleting {object_name}: {e}')
            except Exception as e:
                print(f'Error deleting {object_name}: {e}')

        next_start = list_objects_response.data.next_start_with
        if not next_start:
            break
        start = next_start

    final_list = object_storage_client.list_objects(
        namespace_name=namespace,
        bucket_name=bucket_name,
        prefix=prefix,
        limit=1
    )
    remaining = len(final_list.data.objects)

    print(f'Folder: {folder}')
    print(f'  Deleted objects: {deleted_count}')
    print(f'  Skipped missing objects: {skipped_count}')
    print(f'  Remaining objects under prefix: {remaining}')
    if remaining == 0:
        print(f'  Verification passed: {folder} is now empty or removed.')
    else:
        print(f'  Verification failed: there are still {remaining} object(s) under {prefix}.')

print('Deletion completed.')
