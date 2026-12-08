"""
AWS EC2 Library for TAF
Provides functionality to poll EC2 instances, filter by tags, SSH into machines, and run shell commands.
"""

import json
import time
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# EC2 Describe* calls share an account-wide request-rate budget with the
# control plane. Multi-cluster fusion runs poll several clusters at once and
# hit RequestLimitExceeded with botocore's default of 4 retries (build #19);
# list_instances then returns [] and monitors read that as "0 accelerators".
# Standard mode backs off on throttling errors; 10 attempts rides out bursts.
_CLIENT_CONFIG = Config(retries={"max_attempts": 10, "mode": "standard"})
from typing import List, Dict, Optional, Any
import logging


class AWSBase:
    """Base class for AWS services with common functionality."""

    def __init__(self, access_key, secret_key, session_token=None, endpoint_url=None, boto3_session=None):
        """
        Initialize AWS base client.

        :param access_key: AWS access key
        :param secret_key: AWS secret key
        :param session_token: AWS session token (optional)
        :param endpoint_url: Custom endpoint URL (optional)
        :param boto3_session: Pre-built boto3.Session to use as-is instead of
                               building one from access_key/secret_key/session_token
                               (e.g. an auto-refreshing session from
                               IAMLib.get_boto3_session(), for assumed-role
                               credentials that expire mid-test). Optional.
        """
        logging.basicConfig()
        logging.getLogger('boto3').setLevel(logging.ERROR)
        logging.getLogger('botocore').setLevel(logging.ERROR)
        self.logger = logging.getLogger("AWS_EC2_Util")
        self.endpoint_url = endpoint_url
        if boto3_session is not None:
            self.aws_session = boto3_session
        else:
            self.create_session(access_key, secret_key, session_token)

    def create_session(self, access_key, secret_key, session_token):
        """Create a session to AWS using the credentials provided."""
        try:
            if session_token:
                self.aws_session = boto3.Session(
                    aws_access_key_id=access_key,
                    aws_secret_access_key=secret_key,
                    aws_session_token=session_token)
            else:
                self.aws_session = boto3.Session(
                    aws_access_key_id=access_key,
                    aws_secret_access_key=secret_key)
        except Exception as e:
            self.logger.error(e)

    def create_service_client(self, service_name, region=None):
        """Create a low level client for the service specified."""
        try:
            if region is None:
                return self.aws_session.client(service_name, endpoint_url=self.endpoint_url,
                                               config=_CLIENT_CONFIG)
            else:
                return self.aws_session.client(
                    service_name, region_name=region,
                    endpoint_url=self.endpoint_url, config=_CLIENT_CONFIG)
        except ClientError as e:
            self.logger.error(e)

    def create_service_resource(self, resource_name, region=None):
        """Create a service resource object, to access resources related to service."""
        try:
            if region is None:
                return self.aws_session.resource(resource_name, endpoint_url=self.endpoint_url)
            else:
                return self.aws_session.resource(resource_name, region_name=region, endpoint_url=self.endpoint_url)
        except Exception as e:
            self.logger.error(e)


class EC2Lib(AWSBase):
    """
    EC2 library for managing EC2 instances, including polling, filtering by tags,
    SSH connections, and running shell commands.
    """

    def __init__(self, access_key, secret_key, session_token=None, region=None, endpoint_url=None, boto3_session=None):
        """
        Initialize EC2 client.

        :param access_key: AWS access key
        :param secret_key: AWS secret key
        :param session_token: AWS session token (optional)
        :param region: AWS region (optional, defaults to us-east-1)
        :param endpoint_url: Custom endpoint URL (optional)
        :param boto3_session: Pre-built boto3.Session to use as-is (see AWSBase). Optional.
        """
        super(EC2Lib, self).__init__(access_key, secret_key, session_token, endpoint_url, boto3_session=boto3_session)
        self.region = region or 'us-east-1'
        self.ec2_client = self.create_service_client(service_name="ec2", region=self.region)
        self.ec2_resource = self.create_service_resource(resource_name="ec2", region=self.region)

    def list_instances(self, instance_ids: List[str] = None, filters: List[Dict] = None) -> List[Dict]:
        """
        List EC2 instances with optional filtering.
        
        :param instance_ids: List of specific instance IDs to retrieve
        :param filters: List of filters to apply (e.g., [{'Name': 'instance-state-name', 'Values': ['running']}])
        :return: List of instance dictionaries
        """
        try:
            kwargs = {}
            if instance_ids:
                kwargs['InstanceIds'] = instance_ids
            if filters:
                kwargs['Filters'] = filters
                
            response = self.ec2_client.describe_instances(**kwargs)
            
            instances = []
            for reservation in response['Reservations']:
                for instance in reservation['Instances']:
                    instances.append(instance)
                    
            return instances
        except ClientError as e:
            self.logger.error(f"Error listing instances: {e}")
            return []

    def list_volumes_by_instance_id_with_tags(self, instance_id: str, tags: Dict[str, str] = None) -> List[Dict]:
        """
        List EBS volumes attached to an EC2 instance, filtered by tags.
        :param instance_id: The instance ID of the EC2 instance
        :param tags: Dictionary of tag key-value pairs to filter volumes (e.g., {'Name': 'my-volume', 'Environment': 'prod'})
        :return: List of volume dictionaries matching the instance ID and tags
        """
        try:
            filters = [{'Name': 'attachment.instance-id', 'Values': [instance_id]}]
            # Add tag filters if provided
            if tags:
                for key, value in tags.items():
                    filters.append({
                        'Name': f'tag:{key}',
                        'Values': [value]
                    })
            response = self.ec2_client.describe_volumes(Filters=filters)
            return response.get('Volumes', [])
        except Exception as e:
            self.logger.error(f"Error listing volumes by instance ID {instance_id} with tags: {e}")
            return []

    def get_instances_by_tags(self, tags: Dict[str, str]) -> List[Dict]:
        """
        Get EC2 instances filtered by tags.
        
        :param tags: Dictionary of tag key-value pairs to filter by
        :return: List of matching instance dictionaries
        """
        try:
            filters = []
            for key, value in tags.items():
                filters.append({
                    'Name': f'tag:{key}',
                    'Values': [value]
                })
            
            return self.list_instances(filters=filters)
        except Exception as e:
            self.logger.error(f"Error filtering instances by tags: {e}")
            return []

    def get_instance_by_id(self, instance_id: str) -> Optional[Dict]:
        """
        Get a specific EC2 instance by ID.
        
        :param instance_id: The instance ID to retrieve
        :return: Instance dictionary or None if not found
        """
        try:
            instances = self.list_instances(instance_ids=[instance_id])
            return instances[0] if instances else None
        except Exception as e:
            self.logger.error(f"Error getting instance {instance_id}: {e}")
            return None

    def get_instance_state(self, instance_id: str) -> Optional[str]:
        """
        Get the current state of an EC2 instance.
        
        :param instance_id: The instance ID to check
        :return: Instance state (e.g., 'running', 'stopped', 'pending') or None
        """
        try:
            instance = self.get_instance_by_id(instance_id)
            return instance['State']['Name'] if instance else None
        except Exception as e:
            self.logger.error(f"Error getting instance state for {instance_id}: {e}")
            return None

    def wait_for_instance_state(self, instance_id: str, target_state: str, timeout: int = 300) -> bool:
        """
        Wait for an instance to reach a specific state.
        
        :param instance_id: The instance ID to monitor
        :param target_state: The target state to wait for
        :param timeout: Maximum time to wait in seconds
        :return: True if target state reached, False if timeout
        """
        try:
            start_time = time.time()
            while time.time() - start_time < timeout:
                current_state = self.get_instance_state(instance_id)
                if current_state == target_state:
                    return True
                time.sleep(10)
            return False
        except Exception as e:
            self.logger.error(f"Error waiting for instance state: {e}")
            return False

    def start_instance(self, instance_id: str) -> bool:
        """
        Start an EC2 instance.
        
        :param instance_id: The instance ID to start
        :return: True if successful, False otherwise
        """
        try:
            response = self.ec2_client.start_instances(InstanceIds=[instance_id])
            return response['ResponseMetadata']['HTTPStatusCode'] == 200
        except ClientError as e:
            self.logger.error(f"Error starting instance {instance_id}: {e}")
            return False

    def stop_instance(self, instance_id: str) -> bool:
        """
        Stop an EC2 instance.
        
        :param instance_id: The instance ID to stop
        :return: True if successful, False otherwise
        """
        try:
            response = self.ec2_client.stop_instances(InstanceIds=[instance_id])
            return response['ResponseMetadata']['HTTPStatusCode'] == 200
        except ClientError as e:
            self.logger.error(f"Error stopping instance {instance_id}: {e}")
            return False

    def terminate_instance(self, instance_id: str) -> bool:
        """
        Terminate an EC2 instance.
        
        :param instance_id: The instance ID to terminate
        :return: True if successful, False otherwise
        """
        try:
            response = self.ec2_client.terminate_instances(InstanceIds=[instance_id])
            return response['ResponseMetadata']['HTTPStatusCode'] == 200
        except ClientError as e:
            self.logger.error(f"Error terminating instance {instance_id}: {e}")
            return False

    def get_instance_public_ip(self, instance_id: str) -> Optional[str]:
        """
        Get the public IP address of an EC2 instance.
        
        :param instance_id: The instance ID
        :return: Public IP address or None if not available
        """
        try:
            instance = self.get_instance_by_id(instance_id)
            return instance.get('PublicIpAddress') if instance else None
        except Exception as e:
            self.logger.error(f"Error getting public IP for {instance_id}: {e}")
            return None

    def get_instance_private_ip(self, instance_id: str) -> Optional[str]:
        """
        Get the private IP address of an EC2 instance.
        
        :param instance_id: The instance ID
        :return: Private IP address or None if not available
        """
        try:
            instance = self.get_instance_by_id(instance_id)
            return instance.get('PrivateIpAddress') if instance else None
        except Exception as e:
            self.logger.error(f"Error getting private IP for {instance_id}: {e}")
            return None

    def is_instance_ssm_ready(self, instance_id: str) -> bool:
        """
        Check if an instance is ready for SSM commands.
        
        :param instance_id: The instance ID to check
        :return: True if instance is SSM ready, False otherwise
        """
        try:
            ssm_client = self.create_service_client(service_name="ssm", region=self.region)
            
            # Check if instance is managed by SSM
            response = ssm_client.describe_instance_information(
                Filters=[
                    {
                        'Key': 'InstanceIds',
                        'Values': [instance_id]
                    }
                ]
            )
            
            if response['InstanceInformationList']:
                instance_info = response['InstanceInformationList'][0]
                return instance_info['PingStatus'] == 'Online'
            
            return False
        except Exception as e:
            self.logger.error(f"Error checking SSM readiness for {instance_id}: {e}")
            return False

    def wait_for_ssm_ready(self, instance_id: str, timeout: int = 300) -> bool:
        """
        Wait for an instance to be ready for SSM commands.
        
        :param instance_id: The instance ID to wait for
        :param timeout: Maximum time to wait in seconds
        :return: True if SSM ready, False if timeout
        """
        try:
            start_time = time.time()
            while time.time() - start_time < timeout:
                if self.is_instance_ssm_ready(instance_id):
                    return True
                time.sleep(10)
            return False
        except Exception as e:
            self.logger.error(f"Error waiting for SSM readiness for {instance_id}: {e}")
            return False

    def run_shell_command(self, instance_id: str, command: str, 
                         timeout: int = 30, document_name: str = 'AWS-RunShellScript',
                         check_ssm_ready: bool = True) -> Dict[str, Any]:
        """
        Run a shell command on an EC2 instance via AWS Systems Manager (SSM).
        
        :param instance_id: The instance ID to run the command on
        :param command: The shell command to execute
        :param timeout: Command timeout in seconds
        :param document_name: SSM document name (default: 'AWS-RunShellScript')
        :param check_ssm_ready: Whether to check if instance is SSM ready before executing
        :return: Dictionary with stdout, stderr, and return code
        """
        result = {
            'stdout': '',
            'stderr': '',
            'return_code': -1,
            'success': False
        }
        
        try:
            # Check if instance is SSM ready
            if check_ssm_ready and not self.is_instance_ssm_ready(instance_id):
                result['stderr'] = f"Instance {instance_id} is not ready for SSM commands. Please ensure SSM agent is installed and running."
                self.logger.error(result['stderr'])
                return result
            
            # Create SSM client
            ssm_client = self.create_service_client(service_name="ssm", region=self.region)
            
            # Send command via SSM
            response = ssm_client.send_command(
                InstanceIds=[instance_id],
                DocumentName=document_name,
                Parameters={
                    'commands': [command]
                },
                TimeoutSeconds=timeout
            )
            
            command_id = response['Command']['CommandId']
            
            # Wait for command to complete
            waiter = ssm_client.get_waiter('command_executed')
            waiter.wait(
                CommandId=command_id,
                InstanceId=instance_id,
                WaiterConfig={
                    'Delay': 5,
                    'MaxAttempts': timeout // 5
                }
            )
            
            # Get command output
            output_response = ssm_client.get_command_invocation(
                CommandId=command_id,
                InstanceId=instance_id
            )
            
            result['stdout'] = output_response.get('StandardOutputContent', '')
            result['stderr'] = output_response.get('StandardErrorContent', '')
            result['return_code'] = output_response.get('ResponseCode', -1)
            result['success'] = result['return_code'] == 0
            
        except Exception as e:
            result['stderr'] = f"Error running command on {instance_id} via SSM: {e}"
            self.logger.error(result['stderr'])
                
        return result

    # SSM caps StandardOutputContent at ~24 000 chars; anything larger is
    # returned truncated with "--output truncated--" appended.
    _SSM_OUTPUT_LIMIT = 20000  # conservative threshold — stay well under the cap

    def run_shell_command_large_output(self, instance_id: str, command: str,
                                       timeout: int = 60) -> Dict[str, Any]:
        """
        Run a shell command whose output may exceed the SSM StandardOutputContent
        cap (~24 KB).  The command is executed with stdout redirected to a temp
        file on the instance; the file is then read back in _SSM_OUTPUT_LIMIT-byte
        chunks via ``dd`` and reassembled on the caller side.

        :param instance_id: EC2 instance to run on
        :param command:     Shell command to execute
        :param timeout:     Timeout in seconds for the initial command execution
        :return:            Same dict shape as run_shell_command
                            (stdout, stderr, return_code, success)
        """
        tmpfile = "/tmp/_ssm_large_out.txt"
        result = {'stdout': '', 'stderr': '', 'return_code': -1, 'success': False}

        # SSM-ready check once; skip it on subsequent calls.
        if not self.is_instance_ssm_ready(instance_id):
            result['stderr'] = (
                f"Instance {instance_id} is not SSM-ready")
            self.logger.error(result['stderr'])
            return result

        # Step 1: execute and redirect to tmpfile.
        write_r = self.run_shell_command(
            instance_id,
            f"({command}) > {tmpfile} 2>&1",
            timeout=timeout,
            check_ssm_ready=False,
        )
        if not write_r['success']:
            result['stderr'] = write_r.get('stderr', 'write step failed')
            return result

        # Step 2: get the byte-count of the file.
        size_r = self.run_shell_command(
            instance_id,
            f"wc -c < {tmpfile}",
            timeout=30,
            check_ssm_ready=False,
        )
        if not size_r['success']:
            result['stderr'] = 'wc -c failed: ' + size_r.get('stderr', '')
            return result

        try:
            total_size = int(size_r['stdout'].strip())
        except ValueError:
            result['stderr'] = f"Unexpected wc output: {size_r['stdout']!r}"
            return result

        self.logger.info(
            f"run_shell_command_large_output: {instance_id} — "
            f"output file is {total_size} bytes; reading in "
            f"{self._SSM_OUTPUT_LIMIT}-byte chunks")

        # Step 3: read in chunks.  dd uses block-based seek so each read is O(1).
        assembled = []
        chunk_num = 0
        while chunk_num * self._SSM_OUTPUT_LIMIT < total_size:
            chunk_r = self.run_shell_command(
                instance_id,
                f"dd if={tmpfile} bs={self._SSM_OUTPUT_LIMIT} "
                f"skip={chunk_num} count=1 2>/dev/null",
                timeout=30,
                check_ssm_ready=False,
            )
            if not chunk_r['success']:
                result['stderr'] = (
                    f"chunk {chunk_num} read failed: {chunk_r.get('stderr', '')}")
                return result
            assembled.append(chunk_r['stdout'])
            chunk_num += 1

        result['stdout'] = ''.join(assembled)
        result['return_code'] = 0
        result['success'] = True
        return result

    def read_file_via_ssm(self, instance_id: str, remote_path: str,
                          max_bytes: int = None) -> Dict[str, Any]:
        """
        Read a text file from an instance over SSM in _SSM_OUTPUT_LIMIT-byte
        chunks (``dd`` with block seek, one SSM call per chunk).

        Unlike run_shell_command_large_output this reads an existing file
        whose path the caller owns, so concurrent readers on the same
        instance cannot clobber each other's temp file. Only use it for
        ASCII content (e.g. base64): SSM returns stdout as text.

        :param instance_id: EC2 instance to read from
        :param remote_path: Absolute path of the file on the instance
        :param max_bytes:   Refuse to read files larger than this (None = no cap)
        :return: dict with stdout (file content), stderr, size, success
        """
        result = {'stdout': '', 'stderr': '', 'size': -1, 'success': False}
        size_r = self.run_shell_command(
            instance_id, f"stat -c %s {remote_path}", timeout=60)
        try:
            total_size = int(size_r.get('stdout', '').strip())
        except ValueError:
            result['stderr'] = (
                f"Could not stat {remote_path} on {instance_id}: "
                f"{size_r.get('stderr', '')}")
            return result
        result['size'] = total_size
        if max_bytes is not None and total_size > max_bytes:
            result['stderr'] = (
                f"{remote_path} on {instance_id} is {total_size} bytes, "
                f"over the {max_bytes}-byte cap")
            return result

        assembled = []
        chunk_num = 0
        while chunk_num * self._SSM_OUTPUT_LIMIT < total_size:
            chunk_r = self.run_shell_command(
                instance_id,
                f"dd if={remote_path} bs={self._SSM_OUTPUT_LIMIT} "
                f"skip={chunk_num} count=1 2>/dev/null",
                timeout=60,
                check_ssm_ready=False,
            )
            if not chunk_r['success']:
                result['stderr'] = (
                    f"chunk {chunk_num} read failed: {chunk_r.get('stderr', '')}")
                return result
            assembled.append(chunk_r['stdout'])
            chunk_num += 1

        result['stdout'] = ''.join(assembled)
        result['success'] = True
        return result

    def run_multiple_commands(self, instance_id: str, commands: List[str],
                            timeout: int = 30, document_name: str = 'AWS-RunShellScript',
                            check_ssm_ready: bool = True) -> List[Dict[str, Any]]:
        """
        Run multiple shell commands on an EC2 instance via AWS Systems Manager (SSM).
        
        :param instance_id: The instance ID to run commands on
        :param commands: List of shell commands to execute
        :param timeout: Command timeout in seconds
        :param document_name: SSM document name (default: 'AWS-RunShellScript')
        :param check_ssm_ready: Whether to check if instance is SSM ready before executing
        :return: List of result dictionaries
        """
        results = []
        
        try:
            # Check if instance is SSM ready
            if check_ssm_ready and not self.is_instance_ssm_ready(instance_id):
                # Return failed results for all commands
                for command in commands:
                    results.append({
                        'command': command,
                        'stdout': '',
                        'stderr': f"Instance {instance_id} is not ready for SSM commands. Please ensure SSM agent is installed and running.",
                        'return_code': -1,
                        'success': False
                    })
                return results
            
            # Create SSM client
            ssm_client = self.create_service_client(service_name="ssm", region=self.region)
            
            # Send command via SSM with all commands
            response = ssm_client.send_command(
                InstanceIds=[instance_id],
                DocumentName=document_name,
                Parameters={
                    'commands': commands
                },
                TimeoutSeconds=timeout
            )
            
            command_id = response['Command']['CommandId']
            
            # Wait for command to complete
            waiter = ssm_client.get_waiter('command_executed')
            waiter.wait(
                CommandId=command_id,
                InstanceId=instance_id,
                WaiterConfig={
                    'Delay': 5,
                    'MaxAttempts': timeout // 5
                }
            )
            
            # Get command output
            output_response = ssm_client.get_command_invocation(
                CommandId=command_id,
                InstanceId=instance_id
            )
            
            # Parse the combined output for individual commands
            stdout_content = output_response.get('StandardOutputContent', '')
            stderr_content = output_response.get('StandardErrorContent', '')
            return_code = output_response.get('ResponseCode', -1)
            
            # Split output by commands (assuming each command output is separated by newlines)
            stdout_lines = stdout_content.split('\n') if stdout_content else []
            stderr_lines = stderr_content.split('\n') if stderr_content else []
            
            # Create results for each command
            for i, command in enumerate(commands):
                result = {
                    'command': command,
                    'stdout': stdout_lines[i] if i < len(stdout_lines) else '',
                    'stderr': stderr_lines[i] if i < len(stderr_lines) else '',
                    'return_code': return_code,
                    'success': return_code == 0
                }
                results.append(result)
                
        except Exception as e:
            self.logger.error(f"Error in run_multiple_commands: {e}")
            # Return failed results for all commands
            for command in commands:
                results.append({
                    'command': command,
                    'stdout': '',
                    'stderr': f"Error running multiple commands via SSM: {e}",
                    'return_code': -1,
                    'success': False
                })
                
        return results

    def poll_instances(self, instance_ids: List[str], poll_interval: int = 30, 
                      max_polls: int = 10, target_state: str = 'running') -> Dict[str, bool]:
        """
        Poll multiple instances until they reach a target state or max polls reached.
        
        :param instance_ids: List of instance IDs to poll
        :param poll_interval: Time between polls in seconds
        :param max_polls: Maximum number of polls to perform
        :param target_state: Target state to wait for
        :return: Dictionary mapping instance IDs to success status
        """
        results = {}
        poll_count = 0
        
        while poll_count < max_polls:
            all_ready = True
            
            for instance_id in instance_ids:
                if instance_id not in results or not results[instance_id]:
                    current_state = self.get_instance_state(instance_id)
                    if current_state == target_state:
                        results[instance_id] = True
                    elif current_state in ['terminated', 'shutting-down']:
                        results[instance_id] = False
                    else:
                        all_ready = False
                        results[instance_id] = False
            
            if all_ready:
                break
                
            poll_count += 1
            if poll_count < max_polls:
                time.sleep(poll_interval)
        
        return results

    def poll_instances_by_tag(self, tags: Dict[str, str], poll_interval: int = 30, 
                            max_polls: int = 10, target_state: str = 'running') -> Dict[str, Dict[str, Any]]:
        """
        Poll instances filtered by tags until they reach a target state or max polls reached.
        
        :param tags: Dictionary of tag key-value pairs to filter instances
        :param poll_interval: Time between polls in seconds
        :param max_polls: Maximum number of polls to perform
        :param target_state: Target state to wait for
        :return: Dictionary mapping instance IDs to detailed status information
        """
        results = {}
        poll_count = 0
        
        while poll_count < max_polls:
            # Get instances matching the tags
            instances = self.get_instances_by_tags(tags)
            instance_ids = [instance['InstanceId'] for instance in instances]
            
            all_ready = True
            current_poll_results = {}
            
            for instance in instances:
                instance_id = instance['InstanceId']
                current_state = instance['State']['Name']
                
                status_info = {
                    'instance_id': instance_id,
                    'current_state': current_state,
                    'target_state': target_state,
                    'reached_target': current_state == target_state,
                    'poll_count': poll_count + 1,
                    'public_ip': instance.get('PublicIpAddress'),
                    'private_ip': instance.get('PrivateIpAddress'),
                    'tags': {tag['Key']: tag['Value'] for tag in instance.get('Tags', [])}
                }
                
                if current_state == target_state:
                    status_info['success'] = True
                    current_poll_results[instance_id] = status_info
                elif current_state in ['terminated', 'shutting-down']:
                    status_info['success'] = False
                    status_info['error'] = f"Instance terminated before reaching {target_state}"
                    current_poll_results[instance_id] = status_info
                else:
                    status_info['success'] = False
                    all_ready = False
                    current_poll_results[instance_id] = status_info
            
            # Update results with current poll information
            for instance_id, status_info in current_poll_results.items():
                if instance_id not in results or not results[instance_id].get('success', False):
                    results[instance_id] = status_info
            
            if all_ready:
                break
                
            poll_count += 1
            if poll_count < max_polls:
                time.sleep(poll_interval)
        
        # Add final summary
        for instance_id, status_info in results.items():
            status_info['final_poll_count'] = poll_count
            status_info['max_polls_reached'] = poll_count >= max_polls
        
        return results

    def poll_instances_by_tag_with_ssm(self, tags: Dict[str, str], poll_interval: int = 30, 
                                     max_polls: int = 10, target_state: str = 'running',
                                     ssm_ready: bool = True) -> Dict[str, Dict[str, Any]]:
        """
        Poll instances filtered by tags and optionally check SSM readiness.
        
        :param tags: Dictionary of tag key-value pairs to filter instances
        :param poll_interval: Time between polls in seconds
        :param max_polls: Maximum number of polls to perform
        :param target_state: Target state to wait for
        :param ssm_ready: Whether to also check SSM readiness
        :return: Dictionary mapping instance IDs to detailed status information
        """
        results = {}
        poll_count = 0
        
        while poll_count < max_polls:
            # Get instances matching the tags
            instances = self.get_instances_by_tags(tags)
            instance_ids = [instance['InstanceId'] for instance in instances]
            
            all_ready = True
            current_poll_results = {}
            
            for instance in instances:
                instance_id = instance['InstanceId']
                current_state = instance['State']['Name']
                
                status_info = {
                    'instance_id': instance_id,
                    'current_state': current_state,
                    'target_state': target_state,
                    'reached_target': current_state == target_state,
                    'poll_count': poll_count + 1,
                    'public_ip': instance.get('PublicIpAddress'),
                    'private_ip': instance.get('PrivateIpAddress'),
                    'tags': {tag['Key']: tag['Value'] for tag in instance.get('Tags', [])}
                }
                
                # Check SSM readiness if requested
                if ssm_ready and current_state == target_state:
                    ssm_ready_status = self.is_instance_ssm_ready(instance_id)
                    status_info['ssm_ready'] = ssm_ready_status
                    status_info['ssm_ready_message'] = "SSM ready" if ssm_ready_status else "SSM not ready"
                else:
                    status_info['ssm_ready'] = None
                    status_info['ssm_ready_message'] = "Not checked"
                
                if current_state == target_state:
                    if ssm_ready and not status_info.get('ssm_ready', True):
                        status_info['success'] = False
                        status_info['error'] = f"Instance reached {target_state} but SSM not ready"
                        all_ready = False
                    else:
                        status_info['success'] = True
                    current_poll_results[instance_id] = status_info
                elif current_state in ['terminated', 'shutting-down']:
                    status_info['success'] = False
                    status_info['error'] = f"Instance terminated before reaching {target_state}"
                    current_poll_results[instance_id] = status_info
                else:
                    status_info['success'] = False
                    all_ready = False
                    current_poll_results[instance_id] = status_info
            
            # Update results with current poll information
            for instance_id, status_info in current_poll_results.items():
                if instance_id not in results or not results[instance_id].get('success', False):
                    results[instance_id] = status_info
            
            if all_ready:
                break
                
            poll_count += 1
            if poll_count < max_polls:
                time.sleep(poll_interval)
        
        # Add final summary
        for instance_id, status_info in results.items():
            status_info['final_poll_count'] = poll_count
            status_info['max_polls_reached'] = poll_count >= max_polls
        
        return results

    def get_ebs_volume_by_id(self, volume_id: str) -> Optional[Dict[str, Any]]:
        """
        Get an EBS volume by its ID.
        Returns a volume dict.
        """
        try:
            volume = self.ec2_client.describe_volumes(VolumeIds=[volume_id])
            return volume.get('Volumes', [])[0]
        except Exception as e:
            self.logger.error(f"Error getting volume by id {volume_id}: {e}")
            return None

    def detach_volume(self, volume_id: str, force: bool = False,
                      instance_id: str = None) -> bool:
        """
        Detach an EBS volume from whatever instance it is attached to.

        Used by fault-injection tests to yank a fusion guest volume out from under a KV
        node. `force=True` maps to the AWS ForceDetach flag, which skips the guest OS
        unmount — that is the point for a chaos test, and it is also how AWS documents
        the risk of data loss, so only pass it deliberately.

        :param volume_id: EBS VolumeId to detach
        :param force: pass ForceDetach (skips the OS-level unmount)
        :param instance_id: optional, restricts the detach to this instance
        :return: True if AWS accepted the detach request
        """
        try:
            kwargs = {"VolumeId": volume_id, "Force": force}
            if instance_id:
                kwargs["InstanceId"] = instance_id
            response = self.ec2_client.detach_volume(**kwargs)
            self.logger.info(
                f"Detach requested for volume {volume_id} "
                f"(force={force}, instance={instance_id or 'any'}): "
                f"state={response.get('State')}")
            return True
        except Exception as e:
            self.logger.error(f"Error detaching volume {volume_id}: {e}")
            return False

    def wait_for_volume_state(self, volume_id: str, target_state: str,
                              timeout: int = 300, poll_interval: int = 5) -> bool:
        """
        Poll a volume until it reaches `target_state` (e.g. 'available', 'in-use').

        Returns False on timeout, or if the volume disappears — a deleted volume can
        never reach the target state, so callers get a definite answer rather than
        waiting out the timeout on something that no longer exists.
        """
        import time as _time
        deadline = _time.time() + timeout
        while _time.time() < deadline:
            volume = self.get_ebs_volume_by_id(volume_id)
            if volume is None:
                self.logger.warning(
                    f"Volume {volume_id} no longer exists while waiting for "
                    f"'{target_state}'")
                return False
            state = volume.get("State")
            if state == target_state:
                return True
            self.logger.info(
                f"Volume {volume_id} state={state}, waiting for '{target_state}'")
            _time.sleep(poll_interval)
        self.logger.error(
            f"Volume {volume_id} did not reach '{target_state}' within {timeout}s")
        return False

    def list_volumes_by_cluster_id(self, filters: Dict[str, str] = None) -> List[Dict[str, Any]]:
        """
        List EBS volumes filtered by the cluster id tag ('couchbase-cloud-cluster-id').
        Returns a list of volume dicts.
        """
        if filters is None:
            _filters = []
        else:
            _filters = [{
                'Name': f'tag:{key}', 'Values': [value]
            } for key, value in filters.items() if key != 'iops']
        if 'iops' in filters:
            _filters.append({'Name': 'iops', 'Values': [str(filters['iops'])]})
        volumes = self.ec2_client.describe_volumes(Filters=_filters)
        return volumes.get('Volumes', [])

    def describe_volumes_modifications(self, volume_ids: List[str]) -> List[Dict[str, Any]]:
        """
        Get EBS volume modification history (e.g. an IOPS/size/type change).

        Used to find the real timestamp a gp3 volume's provisioned IOPS was
        changed -- e.g. a Fusion guest volume's 16000->3000 IOPS step-down
        once its active hydration window ends, which has no other
        AWS-visible signal. Volumes never modified are simply absent from
        the response (not an error).

        :param volume_ids: EBS VolumeIds to check (empty list returns [])
        :return: list of modification dicts (VolumeId, OriginalIops,
            TargetIops, StartTime, EndTime, ModificationState, ...)
        """
        if not volume_ids:
            return []
        try:
            response = self.ec2_client.describe_volumes_modifications(VolumeIds=volume_ids)
            return response.get('VolumesModifications', [])
        except Exception as e:
            self.logger.error(f"Error describing volume modifications for {volume_ids}: {e}")
            return []

    def get_ec2_on_demand_hourly_price(self, instance_type: str,
                                        location: str = "US East (N. Virginia)") -> Optional[float]:
        """
        Look up the current AWS on-demand Linux hourly price for an EC2 instance type.

        The Pricing API is only ever queried via the us-east-1 endpoint
        regardless of which region the instance itself runs in (that's an
        AWS API constraint, not a bug) -- so this always creates its own
        'pricing' client pinned to us-east-1, independent of self.region.

        :param instance_type: e.g. "c8gb.4xlarge"
        :param location: Pricing API region name, NOT an AWS region code
            (e.g. "US East (N. Virginia)", not "us-east-1")
        :return: USD/hour, or None if no matching SKU was found (e.g. a
            brand-new instance family not yet in the Pricing API, or a
            region and the caller passed the wrong location string)
        """
        if not hasattr(self, "_pricing_client"):
            self._pricing_client = self.aws_session.client("pricing", region_name="us-east-1")
        try:
            response = self._pricing_client.get_products(
                ServiceCode="AmazonEC2",
                Filters=[
                    {"Type": "TERM_MATCH", "Field": "instanceType", "Value": instance_type},
                    {"Type": "TERM_MATCH", "Field": "location", "Value": location},
                    {"Type": "TERM_MATCH", "Field": "operatingSystem", "Value": "Linux"},
                    {"Type": "TERM_MATCH", "Field": "tenancy", "Value": "Shared"},
                    {"Type": "TERM_MATCH", "Field": "preInstalledSw", "Value": "NA"},
                    {"Type": "TERM_MATCH", "Field": "capacitystatus", "Value": "Used"},
                ],
                MaxResults=1,
            )
            for price_str in response.get("PriceList", []):
                price_doc = json.loads(price_str)
                on_demand = price_doc.get("terms", {}).get("OnDemand", {})
                for term in on_demand.values():
                    for dimension in term.get("priceDimensions", {}).values():
                        usd = dimension.get("pricePerUnit", {}).get("USD")
                        if usd is not None:
                            return float(usd)
            self.logger.warning(
                f"No on-demand price found for instance type {instance_type} in {location}")
            return None
        except Exception as e:
            self.logger.error(f"Error looking up on-demand price for {instance_type}: {e}")
            return None

    def get_hostname_public_ip_mapping(self, dns_name:str="l3ocuqshernpf2ih.sandbox.nonprod-project-avengers.com") -> Optional[str]:
        """
        Get the hostname and public IP mapping of an EC2 instance.
        Returns a dictionary with the hostname and public IP of the instance.
        """
        # Get the hostname and public IP mapping from AWS Route53 hosted zones for the given instance.
        try:
            route53_client = self.create_service_client(service_name="route53", region=self.region)
            # Get all hosted zones
            hosted_zones = route53_client.list_hosted_zones_by_name(DNSName=dns_name).get('HostedZones', [])
            for zone in hosted_zones:
                zone_id = zone['Id'].split('/')[-1]
                # List all resource record sets in the zone
                record_sets_paginator = route53_client.get_paginator('list_resource_record_sets')
                for page in record_sets_paginator.paginate(HostedZoneId=zone_id):
                    record_data = dict()
                    for record in page.get('ResourceRecordSets', []):
                        if record.get('Name', '').rstrip('.').find("svc-") != -1:
                            record_data[record.get('Name')] = record.get('ResourceRecords', [])[0].get('Value')
                    if record_data:
                        return record_data
        except Exception as e:
            self.logger.error(f"Error getting hostname/public IP mapping for record {dns_name}: {e}")
            return {}
        
    def suspend_asg_launch_process(self, asg_names: List[str]) -> None:
        """
        Suspend the Launch scaling process on the given ASGs so that Auto Scaling
        makes no RunInstances calls until the process is resumed.

        Each ASG is suspended independently: one missing/already-deleted ASG must
        not abort the loop and leave the remaining, still-live ASGs unsuspended.

        :param asg_names: List of ASG names to suspend Launch on
        """
        asg_client = self.create_service_client(service_name="autoscaling", region=self.region)
        for name in asg_names:
            self.logger.info(f"Suspending Launch process on ASG {name}")
            try:
                asg_client.suspend_processes(
                    AutoScalingGroupName=name,
                    ScalingProcesses=["Launch"],
                )
            except Exception as e:
                self.logger.error(f"Could not suspend Launch process on ASG {name}: {e}")

    def resume_asg_launch_process(self, asg_names: List[str]) -> None:
        """
        Resume the Launch scaling process on the given ASGs so that Auto Scaling
        resumes making RunInstances calls.

        Each ASG is resumed independently: the CP may have deleted one of these
        ASGs while Launch was suspended (e.g. redeploying a node it gave up on),
        and that one missing ASG must not stop the rest — still-live ASGs left
        permanently Launch-suspended can never self-heal or complete a rebalance
        again, hanging every subsequent wait on this cluster indefinitely.

        :param asg_names: List of ASG names to resume Launch on
        """
        asg_client = self.create_service_client(service_name="autoscaling", region=self.region)
        for name in asg_names:
            self.logger.info(f"Resuming Launch process on ASG {name}")
            try:
                asg_client.resume_processes(
                    AutoScalingGroupName=name,
                    ScalingProcesses=["Launch"],
                )
            except Exception as e:
                self.logger.error(f"Could not resume Launch process on ASG {name}: {e}")

    def describe_subnets(self, subnet_ids: List[str]) -> List[Dict[str, Any]]:
        """
        Describe the given subnets and return their details (including AvailabilityZone).

        :param subnet_ids: List of subnet IDs to describe
        :return: List of subnet dicts
        """
        try:
            response = self.ec2_client.describe_subnets(SubnetIds=subnet_ids)
            return response.get("Subnets", [])
        except Exception as e:
            self.logger.error(f"Error describing subnets {subnet_ids}: {e}")
            return []

    def get_network_acl_associations(self, subnet_ids: list[str]) -> dict[str, dict[str, Any]]:
        """
        Return the network ACL currently associated with each of the given subnets.

        :param subnet_ids: List of subnet IDs
        :return: {subnet_id: {"NetworkAclId": str, "Tags": {key: value}}}. A subnet
            missing from the result had no ACL association visible to this caller.
            Returns {} on error (logged), so callers poll rather than crash.
        """
        if not subnet_ids:
            return {}
        try:
            response = self.ec2_client.describe_network_acls(
                Filters=[{"Name": "association.subnet-id", "Values": list(subnet_ids)}])
        except Exception as e:
            self.logger.error(f"Error describing network ACLs for subnets {subnet_ids}: {e}")
            return {}
        wanted = set(subnet_ids)
        result = {}
        for acl in response.get("NetworkAcls", []):
            tags = {t.get("Key"): t.get("Value") for t in acl.get("Tags", [])}
            for assoc in acl.get("Associations", []):
                subnet_id = assoc.get("SubnetId")
                if subnet_id in wanted:
                    result[subnet_id] = {"NetworkAclId": acl.get("NetworkAclId"),
                                         "Tags": tags}
        return result

    def get_fis_managed_nacl_subnets(self, subnet_ids: list[str]) -> dict[str, str]:
        """
        Return the subset of `subnet_ids` still associated with an FIS-managed network ACL.

        AWS FIS aws:network:disrupt-connectivity clones a subnet's network ACL, tags the
        clone managedByFIS=true, swaps it in for the experiment's duration and swaps the
        original back when the experiment ends. A subnet still associated with a
        managedByFIS ACL after the experiment reached a terminal state therefore never
        got its connectivity restored -- every later test on that subnet would run with
        S3 (or more) still blocked.

        :param subnet_ids: subnet IDs an S3 connectivity disruption targeted
        :return: {subnet_id: network_acl_id} for subnets still on an FIS-managed ACL
        """
        associations = self.get_network_acl_associations(subnet_ids)
        return {
            subnet_id: info.get("NetworkAclId")
            for subnet_id, info in associations.items()
            if str(info.get("Tags", {}).get("managedByFIS", "")).lower() == "true"
        }

    def get_s3_gateway_endpoint(self, vpc_id: str) -> Optional[Dict[str, Any]]:
        """
        Return the S3 Gateway VPC endpoint of `vpc_id` in this client's region, or None.

        :param vpc_id: VPC to look in
        :return: the describe_vpc_endpoints entry (VpcEndpointId, PolicyDocument,
            RouteTableIds, ...). Raises on API error so a caller never mistakes
            "could not look" for "there is none".
        """
        response = self.ec2_client.describe_vpc_endpoints(Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "service-name", "Values": [f"com.amazonaws.{self.region}.s3"]},
            {"Name": "vpc-endpoint-type", "Values": ["Gateway"]},
            {"Name": "vpc-endpoint-state", "Values": ["available"]},
        ])
        endpoints = response.get("VpcEndpoints", [])
        return endpoints[0] if endpoints else None

    def get_vpc_endpoint_policy(self, endpoint_id: str) -> str:
        """Current policy document (JSON string) of a VPC endpoint. Raises on API error."""
        response = self.ec2_client.describe_vpc_endpoints(VpcEndpointIds=[endpoint_id])
        return response["VpcEndpoints"][0].get("PolicyDocument", "")

    def set_vpc_endpoint_policy(self, endpoint_id: str, policy_document: str) -> None:
        """Replace a VPC endpoint's policy document. Raises on API error."""
        self.ec2_client.modify_vpc_endpoint(
            VpcEndpointId=endpoint_id, PolicyDocument=policy_document)

    def get_route_table_ids_for_subnets(self, subnet_ids: List[str],
                                        vpc_id: str) -> Dict[str, Optional[str]]:
        """
        Route table in effect for each subnet: its explicit association, else the VPC's
        main route table.

        :return: {subnet_id: route_table_id or None if neither could be found}.
            Raises on API error.
        """
        tables = self.ec2_client.describe_route_tables(
            Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]).get("RouteTables", [])
        explicit, main = {}, None
        for table in tables:
            for assoc in table.get("Associations", []):
                if assoc.get("Main"):
                    main = table.get("RouteTableId")
                elif assoc.get("SubnetId"):
                    explicit[assoc["SubnetId"]] = table.get("RouteTableId")
        return {subnet: explicit.get(subnet, main) for subnet in subnet_ids}

    def describe_asgs_by_name(self, asg_names: List[str]) -> List[Dict[str, Any]]:
        """
        Describe the given Auto Scaling Groups by name.

        :param asg_names: ASG names (at most 100 per AWS call; batched here)
        :return: List of ASG dicts; ASGs that no longer exist are omitted
        """
        asg_client = self.create_service_client(service_name="autoscaling", region=self.region)
        asgs = []
        names = list(asg_names)
        for i in range(0, len(names), 100):
            paginator = asg_client.get_paginator("describe_auto_scaling_groups")
            for page in paginator.paginate(AutoScalingGroupNames=names[i:i + 100]):
                asgs.extend(page.get("AutoScalingGroups", []))
        return asgs

    def update_asg_capacity(self, asg_name: str, min_size: Optional[int] = None,
                            max_size: Optional[int] = None,
                            desired_capacity: Optional[int] = None) -> bool:
        """
        Change MinSize / MaxSize / DesiredCapacity of an Auto Scaling Group in a
        single UpdateAutoScalingGroup call. Only the arguments that are not None
        are sent.

        Lowering DesiredCapacity below the current instance count makes Auto
        Scaling terminate the surplus instances (Pending ones included).

        :param asg_name: ASG name
        :param min_size: New MinSize (optional)
        :param max_size: New MaxSize (optional)
        :param desired_capacity: New DesiredCapacity (optional)
        :return: True on success, False if the call failed (e.g. ASG deleted)
        """
        kwargs = {"AutoScalingGroupName": asg_name}
        if min_size is not None:
            kwargs["MinSize"] = int(min_size)
        if max_size is not None:
            kwargs["MaxSize"] = int(max_size)
        if desired_capacity is not None:
            kwargs["DesiredCapacity"] = int(desired_capacity)
        asg_client = self.create_service_client(service_name="autoscaling", region=self.region)
        self.logger.info(f"UpdateAutoScalingGroup {kwargs}")
        try:
            asg_client.update_auto_scaling_group(**kwargs)
            return True
        except Exception as e:
            self.logger.error(f"Could not update capacity of ASG {asg_name} ({kwargs}): {e}")
            return False

    def list_asgs(self, filters: List[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        List Auto Scaling Groups (ASGs) filtered by tags.

        :param filters: AWS-style filters in format [{'Name': 'tag:key', 'Values': ['value']}]
        Returns a list of ASG dicts.
        """
        try:
            asg_client = self.create_service_client(service_name="autoscaling", region=self.region)

            # Use pagination with NextToken to get all ASGs matching the specified tags
            asgs = []
            next_token = None

            while True:
                kwargs = {}
                if filters:
                    kwargs['Filters'] = filters
                if next_token:
                    kwargs['NextToken'] = next_token

                response = asg_client.describe_auto_scaling_groups(**kwargs)
                asgs.extend(response.get('AutoScalingGroups', []))

                next_token = response.get('NextToken')
                if not next_token:
                    break

            self.logger.info(f"Found {len(asgs)} fusion ASGs matching filters {filters}")
            return asgs
        except Exception as e:
            self.logger.error(f"Error listing ASGs with filters {filters}: {e}")
            return []
    def get_instance_iam_profile_name(self, instance_id: str) -> Optional[str]:
        """
        Return the IAM instance profile name attached to an EC2 instance.

        Extracts the profile name from the instance's IamInstanceProfile.Arn field.
        Returns None if the instance has no profile or cannot be found.
        """
        instance = self.get_instance_by_id(instance_id)
        if not instance:
            return None
        arn = instance.get("IamInstanceProfile", {}).get("Arn", "")
        # ARN format: arn:aws:iam::<account-id>:instance-profile/<profile-name>
        if "/" in arn:
            return arn.split("/")[-1]
        return None

    def check_iam_instance_profile_exists(self, profile_name: str) -> bool:
        """
        Return True if the named IAM instance profile exists, False if it has been deleted.

        Used after cluster destroy to verify the CP cleaned up the accelerator
        instance profile. Returns True on unexpected errors (conservative — avoids
        false-clean assertions when the API call itself fails).
        """
        iam = self.create_service_client("iam")
        try:
            iam.get_instance_profile(InstanceProfileName=profile_name)
            return True
        except iam.exceptions.NoSuchEntityException:
            return False
        except Exception as e:
            self.logger.warning(
                f"Error checking IAM instance profile {profile_name}: {e}")
            return True

    def get_iam_resource_tags(self, profile_name: str) -> Dict[str, Any]:
        """
        Return tags for an IAM instance profile and every role attached to it.

        :param profile_name: IAM instance profile name (e.g. from get_instance_iam_profile_name)
        :return: {'instance_profile_tags': {key: value, ...},
                  'role_tags': {role_name: {key: value, ...}, ...}}
                 Empty dicts on lookup failure (e.g. profile already deleted).
        """
        result = {"instance_profile_tags": {}, "role_tags": {}}
        iam = self.create_service_client("iam")
        try:
            profile = iam.get_instance_profile(
                InstanceProfileName=profile_name).get("InstanceProfile", {})
        except Exception as e:
            self.logger.error(f"Error getting IAM instance profile {profile_name}: {e}")
            return result

        result["instance_profile_tags"] = {
            t["Key"]: t["Value"] for t in profile.get("Tags", [])}

        for role in profile.get("Roles", []):
            role_name = role.get("RoleName")
            if not role_name:
                continue
            try:
                role_tags = iam.get_role(
                    RoleName=role_name).get("Role", {}).get("Tags", [])
                result["role_tags"][role_name] = {
                    t["Key"]: t["Value"] for t in role_tags}
            except Exception as e:
                self.logger.error(f"Error getting IAM role {role_name}: {e}")

        return result

    def list_snapshots_by_tags(self, filters: List[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        List EBS snapshots owned by this account, filtered by tags.

        :param filters: AWS-style filters [{'Name': 'tag:key', 'Values': ['value']}]
        :return: List of snapshot dicts
        """
        try:
            ec2_client = self.create_service_client(service_name="ec2", region=self.region)
            snapshots = []
            paginator = ec2_client.get_paginator("describe_snapshots")
            page_iterator = paginator.paginate(
                OwnerIds=["self"],
                Filters=filters or []
            )
            for page in page_iterator:
                snapshots.extend(page.get("Snapshots", []))
            self.logger.info(f"Found {len(snapshots)} snapshots matching filters {filters}")
            return snapshots
        except Exception as e:
            self.logger.error(f"Error listing snapshots with filters {filters}: {e}")
            return []

    def describe_ebs_snapshots(self, snapshot_ids: List[str]) -> List[Dict[str, Any]]:
        """
        Describe EBS snapshots by ID, handling batches of up to 200 per request.

        :param snapshot_ids: List of EBS snapshot IDs to describe
        :return: List of snapshot dicts with SnapshotId, Tags, VolumeId, StartTime, State
        """
        if not snapshot_ids:
            return []
        snapshots = []
        chunk_size = 200
        for i in range(0, len(snapshot_ids), chunk_size):
            chunk = snapshot_ids[i:i + chunk_size]
            try:
                resp = self.ec2_client.describe_snapshots(SnapshotIds=chunk)
                snapshots.extend(resp.get("Snapshots", []))
            except Exception as e:
                self.logger.error(f"Error describing snapshots {chunk}: {e}")
        return snapshots

    def describe_ebs_snapshots_by_tags(
            self, tag_filters: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Describe EBS snapshots owned by this account that match the given tag
        filters.  Uses pagination to retrieve all results.

        :param tag_filters: list of boto3-style filter dicts, e.g.
            [{"Name": "tag:BackupID", "Values": ["<backup-id>"]}]
        :return: list of snapshot dicts
        """
        snapshots = []
        paginator = self.ec2_client.get_paginator("describe_snapshots")
        pages = paginator.paginate(
            OwnerIds=["self"],
            Filters=tag_filters,
        )
        try:
            for page in pages:
                snapshots.extend(page.get("Snapshots", []))
        except Exception as e:
            self.logger.error(
                f"Error describing snapshots by tags {tag_filters}: {e}")
        return snapshots
