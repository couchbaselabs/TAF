"""
Created on Oct 13, 2023

@author: umang.agrawal
This file is temporary and will be merged with columnar.py in the same
folder.
"""
import json
import random
import string
import time
from capellaAPI.capella.columnar.CapellaAPI import CapellaAPI as ColumnarAPI
from capellaAPI.capella.columnar.ColumnarAPI_v4 import ColumnarAPIs as ColumnarAPIv4
from sdk_client3 import SDKClient
from cb_server_rest_util.cluster_nodes.cluster_nodes_api import ClusterRestAPI
from TestInput import TestInputServer
from CbasLib.CBASOperations_Rest import CBASHelper


class ColumnarInstance:
    state = None

    def __init__(self, tenant_id, project_id, instance_name=None,
                 instance_id=None, cluster_id=None, instance_endpoint=None,
                 db_users=list(), roles=list()):
        self.tenant_id = tenant_id
        self.project_id = project_id

        self.name = instance_name
        if not instance_name:
            self.name = "Columnar_instance{0}".format(random.randint(1, 100000))

        self.instance_id = instance_id
        self.cluster_id = cluster_id
        self.srv = instance_endpoint

        self.servers = list()
        self.nodes_in_cluster = list()
        self.master = None
        self.cbas_cc_node = self.master

        self.db_users = db_users
        self.columnar_roles = roles
        self.type = "columnar"

        # SDK related objects
        self.sdk_client_pool = None

    def refresh_object(self, servers):
        self.kv_nodes = list()
        self.fts_nodes = list()
        self.cbas_nodes = list()
        self.index_nodes = list()
        self.query_nodes = list()
        self.eventing_nodes = list()
        self.backup_nodes = list()
        self.nodes_in_cluster = list()
        status, content, _ = CBASHelper(servers[0]).get_cluster_details()
        cc_node = None
        if status:
            result = json.loads(content)
            cc_node = result["ccNodeName"].split(":")[0]
            ColumnarInstance.state = result["state"]

        for server in servers:
            if cc_node and cc_node == server.ip:
                self.cbas_cc_node = server
                self.master = server
            server.type = self.type
            if self.type != "default":
                server.memcached_port = "11207"
            if "Data" in server.services or "kv" in server.services:
                self.kv_nodes.append(server)
            if "Query" in server.services or "n1ql" in server.services:
                self.query_nodes.append(server)
            if "Index" in server.services or "index" in server.services:
                self.index_nodes.append(server)
            if "Eventing" in server.services or "eventing" in server.services:
                self.eventing_nodes.append(server)
            if "Analytics" in server.services or "cbas" in server.services:
                self.cbas_nodes.append(server)
            if "Search" in server.services or "fts" in server.services:
                self.fts_nodes.append(server)
            self.nodes_in_cluster.append(server)


class DBUser:
    def __init__(self, userId="", username="Administrator",
                 password="password"):
        self.username = username
        self.password = password
        self.roles = list()
        self.privileges = list()
        self.id = userId

    def __str__(self):
        return self.username


class ColumnarRole:
    def __init__(self, roleId="", role_name=""):
        self.id = roleId
        self.name = role_name
        self.privileges = list()

    def __str__(self):
        return self.name


class ColumnarRBACUtil:
    def __init__(self, log):
        self.log = log

    def create_custom_analytics_admin_user(
            self, pod, tenant, project_id, instance,
            username, password):
        privileges_list = [
            "database_create", "database_drop", "scope_create", "scope_drop",
            "collection_create", "collection_drop", "collection_select",
            "collection_insert", "collection_upsert", "collection_delete",
            "collection_analyze", "view_create", "view_drop", "view_select",
            "index_create", "index_drop", "function_create", "function_drop",
            "function_execute", "link_create", "link_drop", "link_alter",
            "link_connect", "link_disconnect", "link_copy_to",
            "link_copy_from", "link_create_collection", "link_describe",
            "synonym_create", "synonym_drop"
        ]

        resources_privileges_map = {
            "name": "",
            "privileges": privileges_list,
            "type": "instance"
        }

        privileges_payload = self.create_privileges_payload([resources_privileges_map])
        analytics_admin_role = self.create_columnar_role(
            pod, tenant, project_id, instance, "analytics_admin",
            privileges_payload)
        if not analytics_admin_role:
            self.log.error("Failed to create analytics admin role")
            return None
        instance.columnar_roles.append(analytics_admin_role)
        analytics_admin_user = self.create_api_keys(pod, tenant, project_id, instance,
                                                    username, password,
                                                    role_ids=[analytics_admin_role.id])
        instance.db_users.append(analytics_admin_user)
        return analytics_admin_user

    def create_privileges_payload(self, resources_privileges_map=[]):
        def get_entity_obj(entity_obj_map={}, entity_name=""):
            if entity_name in entity_obj_map:
                return entity_obj_map[entity_name]
            else:
                entity_obj = {
                    "privileges": []
                }
                entity_obj_map[entity_name] = entity_obj
                return entity_obj

        privileges_payload = {
            "databases": {},
            "links": {},
            "privileges": []
        }
        for res_priv_map in resources_privileges_map:
            res_name = res_priv_map["name"]
            privs = res_priv_map["privileges"]
            res_type = res_priv_map["type"]
            res_entities = res_name.split(".") if res_name else []

            if res_type == "instance":
                privileges_payload["privileges"].extend(privs)
            elif res_type == "link":
                links_payload = privileges_payload["links"]
                if res_name not in links_payload:
                    links_payload[res_name] = []
                link_obj_privs = links_payload[res_name]
                link_obj_privs.extend(privs)
            else:
                db_name = res_entities[0]
                db_obj = get_entity_obj(privileges_payload["databases"], db_name)
                if res_type == "database":
                    db_obj["privileges"].extend(privs)
                else:
                    if "scopes" not in db_obj:
                        db_obj["scopes"] = {}
                    scope_name = res_entities[1]
                    scope_obj = get_entity_obj(db_obj["scopes"], scope_name)
                    if res_type == "scope":
                        scope_obj["privileges"].extend(privs)
                    else:
                        res_field_name = res_type + "s"
                        entity_name = res_entities[2]
                        if res_field_name not in scope_obj:
                            scope_obj[res_field_name] = {}
                        scope_object_payload = scope_obj[res_field_name]
                        if entity_name not in scope_object_payload:
                            scope_object_payload[entity_name] = []
                        entity_privileges = scope_object_payload[entity_name]
                        entity_privileges.extend(privs)

        return privileges_payload

    def update_api_keys(self, pod, tenant, project_id, instance, user_id, username, password,
            privileges_payload=None, role_ids=[]):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        if not privileges_payload:
            privileges_payload = self.create_privileges_payload()

        api_key_payload = {
            "name": username,
            "password": password,
            "privileges": privileges_payload,
            "roles": role_ids
        }

        resp = columnar_api.update_api_key(tenant.id, project_id, instance.instance_id, user_id,
            api_key_payload)
        if resp.status_code == 200:
            self.log.info("API keys updated successfully")
            return True
        else:
            self.log.critical(str(resp.content))
            return None

    def list_all_roles(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        resp = columnar_api.list_all_roles(tenant.id, project_id, instance.instance_id)
        if resp.status_code == 200:
            self.log.info("Fetching all roles present in columnar")
            resp_json = resp.json()
            roles_data = resp_json["data"]
            roles_name_id = dict()
            for data in roles_data:
                roles_name_id[data["data"]["name"]] = data["data"]["id"]
            return roles_name_id

        elif resp.status_code == 500:
            self.log.critical(str(resp.content))
            return None
        else:
            self.log.critical("Unable to fetch roles from columnar instance")
            self.log.critical("Capella API returned " + str(
                resp.status_code))
            self.log.critical(resp.json()["message"])
            return None


    def create_api_keys(
            self, pod, tenant, project_id, instance, username, password,
            privileges_payload=None, role_ids=[]):

        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        if not privileges_payload:
            privileges_payload = self.create_privileges_payload()

        api_key_payload = {
            "name": username,
            "password": password,
            "privileges": privileges_payload,
            "roles": role_ids
        }

        resp = columnar_api.create_api_keys(
            tenant.id, project_id, instance.instance_id,
            api_key_payload
        )

        if resp.status_code == 201:
            self.log.info("API keys created successfully")
            user_id = json.loads(resp.content).get("id")
            db_user = DBUser(user_id, username, password)
            db_user.roles.extend(role_ids)
            return db_user
        elif resp.status_code == 500:
            self.log.critical(str(resp.content))
            return None
        else:
            self.log.critical("Unable to create API keys")
            self.log.critical("Capella API returned " + str(
                resp.status_code))
            self.log.critical(resp.json()["message"])
            return None

    def delete_api_keys(
            self, pod, tenant, project_id, instance,
            api_key_id):

        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        resp = columnar_api.delete_api_keys(tenant.id, project_id,
                                            instance.instance_id,
                                            api_key_id)

        if resp.status_code == 202:
            self.log.info("Successfully deleted API key {}".format(api_key_id))
            return True
        elif resp.status_code == 500:
            self.log.critical(str(resp.content))
            return False
        else:
            self.log.critical("Unable to delete API keys")
            self.log.critical("Capella API returned " + str(
                resp.status_code))
            self.log.critical(resp.json()["message"])
            return False

    def create_columnar_role(
            self, pod, tenant, project_id, instance,
            role_name, privileges_payload = None):

        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        if not privileges_payload:
            privileges_payload = self.create_privileges_payload()

        role_payload = {
            "name": role_name,
            "privileges": privileges_payload
        }

        resp = columnar_api.create_columnar_role(
            tenant.id, project_id, instance.instance_id,
            role_payload
        )

        if resp.status_code == 201:
            self.log.info("Columnar role created successfully")
            role_id = json.loads(resp.content).get("id")
            columnar_role = ColumnarRole(role_id, role_name)
            return columnar_role
        elif resp.status_code == 500:
            self.log.critical(str(resp.content))
            return None
        else:
            self.log.critical("Unable to create columnar role")
            self.log.critical("Capella API returned " + str(
                resp.status_code))
            self.log.critical(resp.json()["message"])
            return None

    def delete_columnar_role(
            self, pod, tenant, project_id, instance,
            role_id):

        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)

        resp = columnar_api.delete_columnar_role(tenant.id, project_id,
                                                 instance.instance_id,
                                                 role_id)

        if resp.status_code == 204:
            self.log.info(f"Successfully deleted columnar role {role_id}")
            return True
        elif resp.status_code == 500:
            self.log.critical(str(resp.content))
            return False
        else:
            self.log.critical("Unable to delete API keys")
            self.log.critical("Capella API returned " + str(
                resp.status_code))
            self.log.critical(resp.json()["message"])
            return False


class ColumnarUtils:
    def __init__(self, log):
        self.log = log

    """
    Method generates config for creating columnar instance.
    """
    def generate_instance_configuration(
            self, name=None, description=None, provider=None, region=None,
            nodes=0, instance_types=None, support_package=None,
            availability_zone="single", token=None, image=None, image_hash=None):
        if not name:
            name = "Columnar_{0}".format(random.randint(1, 100000))

        if not description:
            description = str(''.join(random.choice(
                string.ascii_letters + string.digits) for _ in range(
                random.randint(1, 256))))

        if not provider:
            provider = random.choice(["aws"])

        if not region:
            if provider == "azure":
                region = random.choice(["eastus2"])
            else:
                region = random.choice(["us-east-2"])

        if not nodes:
            nodes = random.choice([1, 2, 4, 8, 16, 32])

        if not instance_types:
            instance_types = {
                "vcpus": "4vCPUs",
                "memory": "16GB"
            }

        if not support_package:
            support_package = {
                "key": "developerPro",
                "timezone": "PT"
            }

        config = {
            "name": name,
            "description": description,
            "provider": provider,
            "region": region,
            "nodes": nodes,
            "instanceTypes": instance_types,
            "package": support_package,
            "availabilityZone": availability_zone
        }
        if image and token:
            over_ride = {
                "token": token,
                "image": image
            }
            if image_hash:
                over_ride["agent"] = {
                    "hash": image_hash
                }
            config.update({
                "overRide": over_ride
            })
        self.log.debug(f"Columnar Instance deployment config - {str(config)}")
        return config

    def create_instance(self, pod, tenant, instance_config=None, timeout=7200,
                        retries = 1):
        """
        Deploys an instance, retrying the whole deployment on failure.
        """
        for attempt in range(1, retries + 1):
            created = list()
            try:
                return self._deploy_instance(
                    pod, tenant, instance_config, timeout, created)
            except Exception as e:
                self.log.error("Deployment attempt {0}/{1} failed: {2}"
                               .format(attempt, retries, e))
                if created and not self._delete_failed_instance(
                        pod, tenant, created[0]):
                    # No retry. The caller gets the ID to delete it later
                    e.instance_id = created[0]
                    raise
                if attempt == retries:
                    raise
                time.sleep(20)

    def _delete_failed_instance(self, pod, tenant, instance_id):
        """
        Deletes an instance left by a failed deployment.
        Returns True only if the instance is confirmed to be gone.
        """
        failed = ColumnarInstance(tenant.id, tenant.project_id,
                                  instance_id=instance_id)
        try:
            return (self.delete_instance(
                        pod, tenant, tenant.project_id, failed)
                    and self.wait_for_instance_to_be_destroyed(
                        pod, tenant, tenant.project_id, failed))
        except Exception as e:
            self.log.error("Unable to delete columnar instance {0}: {1}"
                           .format(instance_id, e))
            return False

    def _deploy_instance(self, pod, tenant, instance_config=None,
                         timeout=7200, created=None):
        """
        Single deployment attempt. Retries are done by create_instance.
        """
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd, TOKEN_FOR_INTERNAL_SUPPORT=pod.TOKEN)

        if not instance_config:
            instance_config = self.generate_instance_configuration()

        resp = columnar_api.get_deployment_options(tenant.id, None)
        if resp.status_code != 200:
            raise Exception(str(resp.content))
        deployment_options = resp.json()
        instance_config["cidr"] = deployment_options["cidr"]["suggestedBlock"]
        print(instance_config)
        resp = columnar_api.create_columnar_instance(
            tenant.id, tenant.project_id, instance_config)
        if resp.status_code == 201:
            instance_id = json.loads(resp.content).get("id")
            if created is not None:
                created.append(instance_id)
        elif (resp.status_code == 422 and resp.content.decode("utf-8").find(
                "not allowed based on your activation status") != -1):
            self.log.critical("Tenant is not activated yet")
            raise Exception("Tenant is not activated yet")
        else:
            self.log.error("Unable to create columnar instance {0} in project "
                           "{1}, Capella API returned {2}: {3}".format(
                               instance_config["name"], tenant.project_id,
                               resp.status_code, resp.content))
            raise Exception("Cluster deployment failed. Reason: {}".format(
                resp.content))

        time.sleep(5)
        self.log.info("Cluster created with cluster ID: {}" \
                      .format(instance_id))

        start_time = time.time()
        state = None
        while time.time() < start_time + timeout:
            resp = columnar_api.get_specific_columnar_instance(
                tenant.id, tenant.project_id, instance_id)
            if resp.status_code != 200:
                self.log.error(
                    "Unable to fetch details for goldfish cluster {0} with ID "
                    "{1}".format(instance_config["name"], instance_id))
                time.sleep(10)
                continue
            state = json.loads(resp.content)["data"]["state"]
            self.log.info("Cluster %s state: %s" % (instance_id, state))
            if state == "deploying":
                time.sleep(10)
            else:
                break
        if state == "healthy":
            self.log.info(
                "Columnar instance is deployed successfully in %s s" % str(
                    time.time() - start_time))
        else:
            self.log.error("Cluster {0} failed to deploy even after {"
                           "1} seconds. Current cluster state - {2}".format(
                instance_config["name"], str(time.time() - start_time), state))
            raise Exception("Columnar instance {0} is not healthy, state: {1}"
                            .format(instance_id, state))

        return instance_id

    def delete_instance(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        # Retried, as it is rejected while another operation is running
        for attempt in range(5):
            resp = columnar_api.delete_columnar_instance(
                tenant.id, project_id, instance.instance_id)
            # 404: already deleted
            if resp.status_code in [202, 404]:
                return True
            self.log.error("Unable to delete columnar instance {0}/{1}: {2}"
                           .format(instance.name, instance.instance_id,
                                   resp.content))
            if attempt < 4:
                time.sleep(60)
        return False

    def get_instance_info(self, pod, tenant, project_id, instance_id,
                          columnar_api=None):
        if not columnar_api:
            columnar_api = ColumnarAPI(
                pod.url_public, tenant.api_secret_key, tenant.api_access_key,
                tenant.user, tenant.pwd)
        resp = columnar_api.get_specific_columnar_instance(
            tenant.id, project_id, instance_id)
        if resp.status_code != 200:
            self.log.error(
                "Unable to fetch details for Columnar instance with ID "
                "{0}".format(instance_id))
            return None
        return json.loads(resp.content)

    def scale_instance(
            self, pod, tenant, project_id, instance, nodes):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        columnar_instance_info = self.get_instance_info(
            pod, tenant, project_id, instance.instance_id, columnar_api)
        resp = columnar_api.update_columnar_instance(
            tenant.id, project_id, instance.instance_id,
            columnar_instance_info["data"]["name"],
            columnar_instance_info["data"]["description"], nodes)
        if resp.status_code != 202:
            self.log.error("Unable to scale columnar instance {0} - {1}".format(
                instance.name, resp.content))
            return None
        return resp

    def wait_for_instance_to_be_destroyed(
            self, pod, tenant, project_id, instance, timeout=3600):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        end_time = time.time() + timeout
        while time.time() < end_time:
            resp = columnar_api.get_specific_columnar_instance(
                tenant.id, project_id, instance.instance_id)
            # Only 404 means deleted, other errors are retried
            if resp.status_code == 404:
                return True
            self.log.info("Waiting for instance to be deleted, status code: "
                          "{0}".format(resp.status_code))
            time.sleep(10)
        self.log.error("instance {0} deletion failed even after {1} "
                       "seconds".format(instance.name, timeout))
        return False

    def wait_for_instance_scaling_operation(
            self, pod, tenant, project_id, instance, timeout=3600,
            verify_with_backend_cluster=False, expected_num_of_nodes=0):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        end_time = time.time() + timeout
        state = None
        while time.time() < end_time:
            resp = self.get_instance_info(
                pod, tenant, project_id, instance.instance_id, columnar_api)
            if resp:
                state = resp["data"]["state"]
                if state == "scaling":
                    self.log.info("Instance is still scaling. Waiting for 10s.")
                    time.sleep(10)
                else:
                    break
        if state == "healthy":
            if verify_with_backend_cluster:
                self.log.info("Verifying on backend cluster")
                rest = ClusterRestAPI(instance.master)
                end_time = time.time() + timeout
                while time.time() < end_time:
                    status, content = rest.cluster_details()
                    if status:
                        if ("nodes" in content) and (len(content["nodes"]) ==
                                                     expected_num_of_nodes):
                            self.update_columnar_instance_obj(
                                pod, tenant, instance)
                            return True
                    time.sleep(10)
                self.log.error(
                    "Instance was not rebalanced. Expected Nodes - {0}, "
                    "Actual Nodes - {1}.".format(
                        expected_num_of_nodes, len(content["nodes"])))
                self.log.error("This can be due to rebalance job still "
                               "pending on control plane or can be a issue. "
                               "Please verify manually")
                return False
            self.update_columnar_instance_obj(pod, tenant, instance)
            return True
        else:
            self.log.error("Instance {0} failed to scale even after {1} "
                           "seconds. Current instance state - {2}".format(
                instance.name, timeout, state))
            return False

    def allow_ip_on_instance(self, pod, tenant, project_id, instance,
                             ip="0.0.0.0/0", description=""):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.allow_ip(
            tenant.id, project_id, instance.instance_id, ip, description)
        if resp.status_code != 201:
            if (resp.status_code == 422 and resp.json()["errorType"] ==
                    "ErrAllowListsCreateDuplicateCIDR"):
                return True
            else:
                self.log.error(
                    "Unable to add IP {0} to Columnar instance {1} with ID "
                    "{2}".format(ip, instance.name, instance.instance_id))
                if resp.text:
                    self.log.error(f"Following error recieved {resp.text}")
                return False
        return True

    def turn_off_instance(self, pod, tenant, project_id, instance,
                          wait_to_turn_off=True, timeout=900):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.turn_off_instance(tenant.id, project_id,
                                              instance.instance_id)
        if resp.status_code == 202:
            self.log.info("Started turning off instance")
            if wait_to_turn_off:
                if self.wait_for_instance_to_turn_off(
                        pod, tenant, project_id, instance, timeout):
                    return True
                else:
                    return False
        else:
            self.log.error(
                "Instance turn off API failed with status code: {}".format(
                    resp.status_code))
            return False

    def wait_for_instance_to_turn_off(self, pod, tenant, project_id,
                                      instance, timeout=900):
        status = None
        start_time = time.time()
        end_time = start_time + timeout
        # First wait for turn-off job to get picked up by control plane
        while status != 'turning_off' and status != 'turned_off' and time.time() < end_time:
            resp = self.get_instance_info(pod, tenant, project_id,
                                          instance.instance_id)
            status = resp["data"]["state"]
            self.log.info("Waiting for instance to be in turning off state")
            time.sleep(30)
        if status != 'turning_off' and status != 'turned_off':
            self.log.error("Instance turn-off was not initiated by control "
                           "place even after {} seconds".format(timeout))
            return False

        end_time = time.time() + timeout
        while (status == 'turning_off' or not status) and (
                time.time() < end_time):
            resp = self.get_instance_info(
                pod, tenant, project_id, instance.instance_id)
            status = resp["data"]["state"]
            time.sleep(10)
        if status == "turned_off":
            self.log.info("Instance turned off successful. Time taken {0} "
                          "seconds".format(time.time() - start_time))
            return True
        else:
            self.log.error("Failed to turn off the instance")
            return False

    def turn_on_instance(self, pod, tenant, project_id, instance,
                         wait_to_turn_on=True, timeout=900):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.turn_on_instance(tenant.id, project_id,
                                             instance.instance_id)
        if resp.status_code == 202:
            self.log.info("Started turning on instance")
            if wait_to_turn_on:
                if self.wait_for_instance_to_turn_on(
                        pod, tenant, project_id, instance, timeout):
                    return True
                else:
                    return False
        else:
            self.log.error(
                "Instance turn on API failed with status code: {}".format(
                    resp.status_code))
            return False

    def wait_for_instance_to_turn_on(self, pod, tenant, project_id,
                                     instance, timeout=900):
        status = None
        start_time = time.time()
        end_time = start_time + timeout
        # First wait for turn-on job to get picked up by control plane
        while status != 'turning_on' and status != 'healthy' and time.time() < end_time:
            resp = self.get_instance_info(pod, tenant, project_id,
                                          instance.instance_id)
            status = resp["data"]["state"]
            self.log.info("Waiting for instance to be in turning on state, current state : {}".format(status))
            time.sleep(30)
        if status != 'turning_on' and status != 'healthy':
            self.log.error("Instance turn-on was not initiated by control "
                           "place even after {} seconds".format(timeout))
            return False

        end_time = time.time() + timeout
        while (status == 'turning_on' or not status) and (
                time.time() < end_time):
            resp = self.get_instance_info(
                pod, tenant, project_id, instance.instance_id)
            status = resp["data"]["state"]
            self.log.info("Instance is still turning on")
            time.sleep(20)
        if status == "healthy":
            self.log.info("Instance turned on successful. Time take {0} "
                          "seconds".format(time.time() - start_time))
            self.update_columnar_instance_obj(pod, tenant, instance)
            return True
        else:
            self.log.error("Failed to turn on the instance")
            return False

    def create_couchbase_cloud_qe_user(self, pod, tenant, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd, TOKEN_FOR_INTERNAL_SUPPORT=pod.TOKEN)
        resp = columnar_api.create_analytics_admin_user(instance.instance_id)
        if resp.status_code == 200:
            self.log.info("Created user: %s: %s" % (resp.json()["username"], resp.json()["password"]))
            return resp.json()["username"], resp.json()["password"]
        elif resp.status_code == 422 and resp.json()[
            "errorType"] == "ErrDataplaneUserNameExists":
            if self.delete_couchbase_cloud_qe_user(pod, tenant, instance):
                return self.create_couchbase_cloud_qe_user(
                    pod, tenant, instance)
            else:
                return None, None
        else:
            self.log.error("Unable to create user couchbase-cloud-qe: {}".format(resp.json()))
            return None, None

    def delete_couchbase_cloud_qe_user(self, pod, tenant, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd, TOKEN_FOR_INTERNAL_SUPPORT=pod.TOKEN)
        resp = columnar_api.delete_analytics_admin_user(instance.instance_id)
        if resp.status_code == 204:
            self.log.info("Deleted user couchbase-cloud-qe")
            return True
        else:
            self.log.error("Unable to delete user couchbase-cloud-qe")
            return False

    def update_columnar_instance_obj(self, pod, tenant, instance):
        info_resp = self.get_instance_info(
            pod=pod, tenant=tenant, project_id=tenant.project_id,
            instance_id=instance.instance_id)

        if not info_resp:
            raise Exception(
                "Failed fetching connection string for following instance - "
                "{0}".format(instance.instance_id))

        instance.name = str(info_resp["data"]["name"])
        instance.srv = info_resp["data"]["config"]["endpoint"]
        instance.cluster_id = info_resp["data"]["config"]["clusterId"]

        if not instance.master:
            # Fixing the instance master node, such that master node ip and
            # hostname is instance's connection string, port is 18091 and
            # username and password are couchbase-cloud-qe and it's
            # password. This is done so that when the cluster scales or
            # turns on/off or is restored the connection string does not
            # change even if the nodes in the backend cluster changes.
            instance.master = TestInputServer()
            instance.master.ip = instance.srv
            instance.master.hostname = instance.srv
            instance.master.port = "18091"
            instance.master.type = "columnar"
            instance.master.memcached_port = "11207"
            instance.master.rest_username = instance.username
            instance.master.rest_password = instance.password
        else:
            instance.master.ip = instance.srv
            instance.master.hostname = instance.srv

        for i in range(0, 10):
            try:
                rest = ClusterRestAPI(instance.master)
                break
            except Exception as err:
                if i == 9:
                    raise Exception(str(err))
                else:
                    self.log.info(
                        "DNS entry for the cluster might not have propogated, "
                        "hence waiting for 1 minutes to retry.")
                    time.sleep(60)

        status, content = rest.cluster_details()
        if not status:
            raise Exception("Error while fetching pools/default using "
                            "connection string")

        instance.servers = list()

        for t_server in content["nodes"]:
            temp_server = TestInputServer()
            temp_server.ip = t_server.get("hostname").replace(":8091", "")
            temp_server.hostname = t_server.get("hostname")
            temp_server.services = t_server.get("services")
            temp_server.port = "18091"
            temp_server.type = "columnar"
            temp_server.memcached_port = "11207"
            temp_server.rest_username = instance.username
            temp_server.rest_password = instance.password
            instance.servers.append(temp_server)
        instance.nodes_in_cluster = instance.servers
        instance.cbas_cc_node = instance.servers[0]
        instance.master.srv = instance.master.ip
        instance.refresh_object(instance.servers)
        instance.master.ip = instance.cbas_cc_node.ip
        instance.master.hostname = instance.cbas_cc_node.hostname

    def list_backups(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        page = 1
        backups = list()
        while True:
            resp = columnar_api.list_backups(
                tenant_id=tenant.id, project_id=project_id,
                instance_id=instance.instance_id, page=page)
            if resp.status_code == 200:
                info = resp.json()
                backups.extend(info["data"])
                if ("last" in info["cursor"]["pages"]) and (
                        info["cursor"]["pages"]["last"] > page):
                    page += 1
                else:
                    break
            else:
                break
        return backups

    def get_backup_info(self, pod, tenant, project_id, instance, backup_id):
        backups = self.list_backups(
            pod=pod, tenant=tenant, project_id=project_id, instance=instance)
        for backup in backups:
            if backup["data"]["id"] == backup_id:
                return backup["data"]
        return None

    def create_backup(self, pod, tenant, project_id, instance,
                      retention_time=0):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.create_backup(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, retention=retention_time)
        if resp.status_code == 202:
            return resp.json()
        else:
            self.log.error(f"Unable to create backup for columnar cluster "
                           f"{instance.instance_id}")
            return None

    def delete_backup(self, pod, tenant, project_id, instance,
                      backup_id):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.delete_backup(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, backup_id=backup_id)
        if resp.status_code == 202:
            return resp.json()
        else:
            self.log.error(f"Unable to delete backup for columnar cluster "
                           f"{instance.instance_id}")
            return None

    def wait_for_backup_to_complete(self, pod, tenant, project_id, instance,
                                    backup_id, timeout=3600):
        start_time = time.time()
        backup_state = None
        not_found_count = 0
        while backup_state != "complete" and time.time() < start_time + timeout:
            backup_info = self.get_backup_info(
                pod=pod, tenant=tenant, project_id=project_id,
                instance=instance, backup_id=backup_id)
            if not backup_info:
                self.log.error(
                    f"Backup with backup id: {backup_id}, Not found")
                if not_found_count > 10:
                    self.fail(f"Backup with backup id: {backup_id}, Not found")
                else:
                    not_found_count += 1
                    time.sleep(60)
            else:
                backup_state = backup_info["progress"]["status"]
                self.log.info(
                    f"Waiting for backup to be completed, current state: {backup_state}")
                time.sleep(60)
        if backup_state != "complete":
            self.log.error(
                f"Failed to create backup with timeout of {timeout}")
            return False
        else:
            self.log.info("Successfully created backup in {} seconds".format(
                time.time() - start_time))
            return True

    def list_restores(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        page = 1
        restores = list()
        while True:
            resp = columnar_api.list_restores(
                tenant_id=tenant.id, project_id=project_id,
                instance_id=instance.instance_id, page=page)
            if resp.status_code == 200:
                info = resp.json()
                restores.extend(info["data"])
                if info["cursor"]["pages"]["last"] > page:
                    page += 1
                else:
                    break
            else:
                break
        return restores

    def get_restore_info(self, pod, tenant, project_id, instance, restore_id):
        restores = self.list_restores(
            pod=pod, tenant=tenant, project_id=project_id, instance=instance)
        for restore in restores:
            if restore["data"]["id"] == restore_id:
                return restore["data"]
        return None

    def restore_backup(self, pod, tenant, project_id, instance, backup_id):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.create_restore(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, backup_id=backup_id)
        if resp.status_code == 202:
            return resp.json()
        else:
            self.log.error(f"Unable to restore backup backup for columnar "
                           f"cluster {instance.instance_id}")
            return None

    def wait_for_restore_to_complete(self, pod, tenant, project_id,
                                     instance, restore_id, timeout=3600):
        start_time = time.time()
        restore_state = None
        while restore_state != "complete" and time.time() < start_time + timeout:
            restore_info = self.get_restore_info(
                pod=pod, tenant=tenant, project_id=project_id,
                instance=instance, restore_id=restore_id)
            if not restore_info:
                self.log.error(
                    f"Restore with id: {restore_id}, Not found")
            restore_state = restore_info["status"]
            self.log.info(
                f"Waiting for restore to be completed, current state:"
                f" {restore_state}")
            time.sleep(60)
        if restore_state != "complete":
            self.log.error(
                f"Failed to restore backup with timeout of {timeout}")
            return False
        else:
            self.log.info("Successfully restored backup in {} seconds".format(
                time.time() - start_time))
            return True

    def get_maintenance_job_status(self, pod, tenant, project_id, instance,
                                   maintenance_job_id):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.get_maintenance_job_status(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, job_id=maintenance_job_id)
        if resp.status_code == 200:
            return resp.json()
        else:
            return None

    def wait_for_maintenance_job_to_complete(
            self, pod, tenant, project_id, instance, maintenance_job_id,
            timeout=3600):
        start_time = time.time()
        job_state = None
        while job_state != "completed" and time.time() < start_time + timeout:
            job_info = self.get_maintenance_job_status(
                pod=pod, tenant=tenant, project_id=project_id,
                instance=instance, maintenance_job_id=maintenance_job_id)
            if not job_info:
                self.log.error(
                    f"Maintenance job with id: {maintenance_job_id}, Not found")
            job_state = job_info["data"]["execution"]["status"]
            self.log.info(
                f"Waiting for maintenance job to be completed, current state:"
                f" {job_state}")
            time.sleep(60)
        if job_state != "completed":
            self.log.error(
                f"Failed to complete maintenance job with timeout of"
                f" {timeout}")
            return False
        else:
            self.log.info("Successfully completed maintenance job in {} "
                          "seconds".format(time.time() - start_time))
            return True

    def wait_for_instance_to_be_healthy(self, pod, tenant, instance,
                                        timeout=3600):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        start_time = time.time()
        state = None
        while state != "healthy" and time.time() < start_time + timeout:
            resp = columnar_api.get_specific_columnar_instance(
                tenant.id, tenant.project_id, instance.instance_id)
            if resp.status_code != 200:
                self.log.error(
                    "Unable to fetch details for Columnar cluster {0} with ID "
                    "{1}".format(instance.name, instance.instance_id))
                time.sleep(10)
                continue
            state = json.loads(resp.content)["data"]["state"]
            self.log.info("Cluster %s state: %s" % (
                instance.instance_id, state))
            if state == "healthy":
                break
            else:
                time.sleep(10)
        if state == "healthy":
            return True
        else:
            return False

    def create_schedule_backup(
            self, pod, tenant, project_id, instance, interval, retention,
            start_time):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.schedule_backup_create_update(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, interval=interval,
            retention=retention, start_time=start_time)
        if resp.status_code != 204:
            self.log.error(
                "Failed to create scheduled backup with status code : "
                "{}".format(resp.status_code))
            return False
        return True

    def create_schedule_on_off(
            self, pod, tenant, project_id, instance, days, timezone):
        columnar_api = ColumnarAPI(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user, tenant.pwd)
        resp = columnar_api.schedule_on_off(
            tenant_id=tenant.id, project_id=project_id,
            instance_id=instance.instance_id, days=days,
            timezone=timezone)
        if resp.status_code != 200:
            self.log.error(
                "Failed to create scheduled on-off with status code : "
                "{}".format(resp.status_code))
            return False
        return True

    # ---------------------------------------------------------------------------
    # Cloud snapshot backup methods (v4 public API)
    # ---------------------------------------------------------------------------

    def create_cloud_snapshot_backup(self, pod, tenant, project_id, instance,
                                     retention=None):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.create_cloud_snapshot_backup(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id, retention=retention)
        if resp.status_code == 202:
            return resp.json()
        self.log.error(
            "Failed to create cloud snapshot backup for instance {}, "
            "status: {}".format(instance.instance_id, resp.status_code))
        return None

    def list_cloud_snapshot_backups(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        page = 1
        backups = []
        while True:
            resp = columnar_api.list_cloud_snapshot_backups(
                organizationId=tenant.id, projectId=project_id,
                instanceId=instance.instance_id, page=page)
            if resp.status_code == 200:
                info = resp.json()
                backups.extend(info.get("data", []))
                pages = info.get("cursor", {}).get("pages", {})
                if pages.get("last", page) > page:
                    page += 1
                else:
                    break
            else:
                break
        return backups

    def get_cloud_snapshot_backup_info(self, pod, tenant, project_id, instance,
                                       backup_id):
        backups = self.list_cloud_snapshot_backups(
            pod=pod, tenant=tenant, project_id=project_id, instance=instance)
        for backup in backups:
            if backup.get("data", {}).get("id") == backup_id:
                return backup.get("data")
        return None

    def update_cloud_snapshot_backup_retention(self, pod, tenant, project_id,
                                               instance, backup_id, retention):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.update_cloud_snapshot_backup_retention(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id, backupId=backup_id,
            retention=retention)
        if resp.status_code == 204:
            return True
        self.log.error(
            "Failed to update retention for cloud snapshot backup {}, "
            "status: {}".format(backup_id, resp.status_code))
        return False

    def delete_cloud_snapshot_backup(self, pod, tenant, project_id, instance,
                                     backup_id):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.delete_cloud_snapshot_backup(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id, backupId=backup_id)
        if resp.status_code == 202:
            return resp.json()
        self.log.error(
            "Failed to delete cloud snapshot backup {}, "
            "status: {}".format(backup_id, resp.status_code))
        return None

    def restore_cloud_snapshot_backup(self, pod, tenant, project_id, instance,
                                      backup_id):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.restore_cloud_snapshot_backup(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id, backupId=backup_id)
        if resp.status_code == 202:
            return resp.json()
        self.log.error(
            "Failed to restore cloud snapshot backup {}, "
            "status: {}".format(backup_id, resp.status_code))
        return None

    def list_cloud_snapshot_restores(self, pod, tenant, project_id, instance):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        page = 1
        restores = []
        while True:
            resp = columnar_api.list_cloud_snapshot_restores(
                organizationId=tenant.id, projectId=project_id,
                instanceId=instance.instance_id, page=page)
            if resp.status_code == 200:
                info = resp.json()
                restores.extend(info.get("data", []))
                pages = info.get("cursor", {}).get("pages", {})
                if pages.get("last", page) > page:
                    page += 1
                else:
                    break
            else:
                break
        return restores

    def get_cloud_snapshot_restore_info(self, pod, tenant, project_id, instance,
                                        restore_id):
        restores = self.list_cloud_snapshot_restores(
            pod=pod, tenant=tenant, project_id=project_id, instance=instance)
        for restore in restores:
            if restore.get("data", {}).get("id") == restore_id:
                return restore.get("data")
        return None

    def wait_for_cloud_snapshot_backup_to_complete(self, pod, tenant, project_id,
                                                   instance, backup_id,
                                                   timeout=3600):
        start_time = time.time()
        backup_state = None
        not_found_count = 0
        while backup_state != "complete" and time.time() < start_time + timeout:
            backup_info = self.get_cloud_snapshot_backup_info(
                pod=pod, tenant=tenant, project_id=project_id,
                instance=instance, backup_id=backup_id)
            if not backup_info:
                self.log.error(
                    "Cloud snapshot backup {} not found".format(backup_id))
                not_found_count += 1
                if not_found_count > 10:
                    self.fail("Cloud snapshot backup {} not found after 10 "
                              "retries".format(backup_id))
                time.sleep(60)
                continue
            backup_state = backup_info.get("progress", {}).get("status")
            self.log.info(
                "Waiting for cloud snapshot backup to complete, current "
                "state: {}".format(backup_state))
            time.sleep(60)
        if backup_state != "complete":
            self.log.error(
                "Cloud snapshot backup {} did not complete within {} "
                "seconds".format(backup_id, timeout))
            return False
        self.log.info("Cloud snapshot backup {} completed in {} seconds".format(
            backup_id, time.time() - start_time))
        return True

    def wait_for_cloud_snapshot_restore_to_complete(self, pod, tenant, project_id,
                                                    instance, restore_id,
                                                    timeout=3600):
        start_time = time.time()
        restore_state = None
        while restore_state != "complete" and time.time() < start_time + timeout:
            restore_info = self.get_cloud_snapshot_restore_info(
                pod=pod, tenant=tenant, project_id=project_id,
                instance=instance, restore_id=restore_id)
            if not restore_info:
                self.log.error(
                    "Cloud snapshot restore {} not found".format(restore_id))
                time.sleep(60)
                continue
            restore_state = restore_info.get("status")
            self.log.info(
                "Waiting for cloud snapshot restore to complete, current "
                "state: {}".format(restore_state))
            time.sleep(60)
        if restore_state != "complete":
            self.log.error(
                "Cloud snapshot restore {} did not complete within {} "
                "seconds".format(restore_id, timeout))
            return False
        self.log.info("Cloud snapshot restore {} completed in {} seconds".format(
            restore_id, time.time() - start_time))
        return True

    def upsert_cloud_snapshot_backup_schedule(self, pod, tenant, project_id,
                                              instance, interval, retention,
                                              start_time):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.upsert_cloud_snapshot_backup_schedule(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id, interval=interval,
            retention=retention, start_time=start_time)
        if resp.status_code == 204:
            return True
        self.log.error(
            "Failed to upsert cloud snapshot backup schedule for instance {}, "
            "status: {}".format(instance.instance_id, resp.status_code))
        return False

    def get_cloud_snapshot_backup_schedule(self, pod, tenant, project_id,
                                           instance):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.get_cloud_snapshot_backup_schedule(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id)
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 204:
            return None
        self.log.error(
            "Failed to get cloud snapshot backup schedule for instance {}, "
            "status: {}".format(instance.instance_id, resp.status_code))
        return None

    def delete_cloud_snapshot_backup_schedule(self, pod, tenant, project_id,
                                              instance):
        columnar_api = ColumnarAPIv4(
            pod.url_public, tenant.api_secret_key, tenant.api_access_key,
            tenant.user)
        resp = columnar_api.delete_cloud_snapshot_backup_schedule(
            organizationId=tenant.id, projectId=project_id,
            instanceId=instance.instance_id)
        if resp.status_code == 204:
            return True
        self.log.error(
            "Failed to delete cloud snapshot backup schedule for instance {}, "
            "status: {}".format(instance.instance_id, resp.status_code))
        return False

