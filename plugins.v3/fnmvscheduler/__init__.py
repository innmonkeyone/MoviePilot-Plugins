import time
import os
import threading
import json
import random
import re
import requests
from typing import Any, List, Dict, Tuple, Optional
from pathlib import Path
from datetime import datetime, timedelta
from dataclasses import dataclass

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.date import DateTrigger
from apscheduler.jobstores.base import JobLookupError
from apscheduler.triggers.cron import CronTrigger

from app.core.config import settings
from app.core.event import eventmanager, Event
from app.helper.mediaserver import MediaServerHelper
from app.plugins import _PluginBase
from app.schemas import ServiceInfo, MediaServerLibrary, MediaServerConf, TransferInfo
from app.core.context import MediaInfo
from app.schemas.types import EventType
from app.schemas.file import FileItem
from app.log import logger, log_settings
from app.schemas import NotificationType

# 导入 fnapi
import app.modules.trimemedia.api as fnapi
from app.utils.url import UrlUtils



class Fnmvscheduler2(_PluginBase):
    # 插件名称
    plugin_name = "飞牛影视调度器2"
    # 插件描述
    plugin_desc = "根据平台整理通告，按设置的模式智能触发飞牛影视媒体库扫描。"
    # 插件图标
    plugin_icon = "https://raw.githubusercontent.com/EWEDLCM/MoviePilot-Plugins/main/icons/fnmv.png"
    # 插件版本
    plugin_version = "3.1.0"
    # 插件作者
    plugin_author = "innmonkey"
    # 作者主页
    author_url = "https://github.com/innmonkeyone/MoviePilot-Plugins"
    # 插件配置项ID前缀
    plugin_config_prefix = "fnmvscheduler2_"
    # 加载顺序
    plugin_order = 1
    # 可使用的用户级别
    auth_level = 1

    # 私有属性
    _enabled = False
    _run_once = False
    _check_tasks_once = False
    _scan_rules: str = ""
    _selected_mediaservers: List[str] = []
    _scan_lock = threading.Lock()
    _task_scheduler: Optional[BackgroundScheduler] = None
    _clear_log_once = False 
    _auto_clear_log = False 
    _cron_schedule: str = "0 8 * * 1" 
    _precision_scan_enabled = False 
    _signature_manager = None 
    _library_scan_requests = {} 
    _token_manager = None 
    _precision_scan_notify = False 
    _precision_scan_msgtype = None 

    def init_plugin(self, config: dict = None):
        if config:
            self._enabled = config.get("enabled", False)
            self._run_once = config.get("run_once", False)
            self._scan_rules = config.get("scan_rules", "")
            self._check_tasks_once = config.get("check_tasks_once", False)
            self._selected_mediaservers = config.get("selected_mediaservers", [])
            self._clear_log_once = config.get("clear_log_once", False)
            self._auto_clear_log = config.get("auto_clear_log", False)
            self._cron_schedule = config.get("cron_schedule", "0 8 * * 1") # 从配置中读取Cron表达式
            self._precision_scan_enabled = config.get("precision_scan_enabled", False)
            self._precision_scan_notify = config.get("precision_scan_notify", False)
            self._precision_scan_msgtype = config.get("precision_scan_msgtype")

        self._task_scheduler = BackgroundScheduler(timezone=settings.TZ)

        # 初始化签名管理器和Token管理器
        self._signature_manager = SignatureManager()
        self._token_manager = Fnmvscheduler2.TokenManager()

        if self._enabled and self._run_once:
            logger.info("【飞牛影视调度器】检测到 '媒体库获取测试' 选项已勾选...")
            run_once_scheduler = BackgroundScheduler(timezone=settings.TZ)
            run_once_scheduler.add_job(
                func=self._execute_and_reset,
                trigger=DateTrigger(run_date=datetime.now() + timedelta(seconds=3)),
                name="Log Media Libraries Once"
            )
            run_once_scheduler.start()

        if self._enabled and self._check_tasks_once:
            logger.info("【飞牛影视调度器】检测到 '获取扫描队列测试' 选项已勾选，准备执行一次性任务检查...")
            check_scheduler = BackgroundScheduler(timezone=settings.TZ)
            check_scheduler.add_job(
                func=self._execute_check_and_reset,
                trigger=DateTrigger(run_date=datetime.now() + timedelta(seconds=3)),
                name="Check Running Tasks Once"
            )
            check_scheduler.start()

        if self._enabled and self._clear_log_once:
            logger.info("【飞牛影视调度器】检测到 '清除日志' 选项已勾选，准备执行一次性日志清空...")
            clear_log_scheduler = BackgroundScheduler(timezone=settings.TZ)
            clear_log_scheduler.add_job(
                func=self._execute_clear_log_and_reset,
                trigger=DateTrigger(run_date=datetime.now() + timedelta(seconds=3)),
                name="Clear Log Once"
            )
            clear_log_scheduler.start()

        
        # 注意：日志清理定时任务现在通过 get_service() 方法向 MoviePilot 框架注册
        # 框架会统一管理定时任务，不再需要手动调度


        logger.info("【飞牛影视调度器】插件初始化状态：")
        logger.info(f"  - 插件启用: {self._enabled}")
        logger.info(f"  - 媒体库获取测试 (run_once): {self._run_once}")
        logger.info(f"  - 获取扫描队列测试 (check_tasks_once): {self._check_tasks_once}")
        logger.info(f"  - 一次性清除日志 (clear_log_once): {self._clear_log_once}")
        logger.info(f"  - 自动清除日志 (auto_clear_log): {self._auto_clear_log}")
        logger.info(f"  - 定期日志Cron表达式: {self._cron_schedule}")
        logger.info(f"  - 定义的扫描规则: {self._parse_scan_rules()}")
        logger.info(f"  - 生效的媒体服务器: {self._selected_mediaservers if self._selected_mediaservers else '所有'}")
        logger.info(f"  - 精确扫描功能: {self._precision_scan_enabled}")
        logger.info(f"  - 开启通知: {self._precision_scan_notify}")
        logger.info(f"  - 通知渠道: {self._precision_scan_msgtype or 'SiteMessage'}")


    def _execute_clear_log_cron(self):
        """
        执行Cron定时清除日志任务。
        """
        try:
            logger.info("【飞牛影视调度器】执行Cron定时清除日志任务...")
            # 清空主日志文件
            main_log_file_path = log_settings.LOG_PATH / "plugins" / "fnmvscheduler2.log"
            if main_log_file_path.exists():
                with open(main_log_file_path, 'w', encoding='utf-8') as f:
                    f.truncate(0)
                logger.info(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 已清空。")
            else:
                logger.warning(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 不存在，无需清空。")

            # 删除备份日志文件
            log_dir = log_settings.LOG_PATH / "plugins"
            if log_dir.exists() and log_dir.is_dir():
                for file in os.listdir(log_dir):
                    if file.startswith("fnmvscheduler2.log.") and file.endswith(tuple(str(i) for i in range(10))): # 匹配 .N 结尾的备份文件
                        backup_file_path = log_dir / file
                        os.remove(backup_file_path)
                        logger.info(f"【飞牛影视调度器】已删除备份日志文件: '{backup_file_path}'")
            
        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行Cron定时清除日志时发生错误: {e}")

    def clear_log_service(self):
        """
        专门用于MoviePilot框架定时服务的日志清理方法。
        这个方法只执行日志清理，不包含其他逻辑。
        """
        try:
            # 清空主日志文件
            main_log_file_path = log_settings.LOG_PATH / "plugins" / "fnmvscheduler2.log"
            if main_log_file_path.exists():
                with open(main_log_file_path, 'w', encoding='utf-8') as f:
                    f.truncate(0)
                logger.info(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 已清空。")
            else:
                logger.warning(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 不存在，无需清空。")

            # 删除备份日志文件
            log_dir = log_settings.LOG_PATH / "plugins"
            if log_dir.exists() and log_dir.is_dir():
                deleted_count = 0
                for file in os.listdir(log_dir):
                    if file.startswith("fnmvscheduler.log.") and file.endswith(tuple(str(i) for i in range(10))): # 匹配 .N 结尾的备份文件
                        backup_file_path = log_dir / file
                        os.remove(backup_file_path)
                        deleted_count += 1
                
                if deleted_count > 0:
                    logger.info(f"【飞牛影视调度器】已删除 {deleted_count} 个备份日志文件。")
            
            logger.info("【飞牛影视调度器】定时日志清理任务完成。")
            
        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行定时日志清理时发生错误: {e}")

    def get_service(self) -> List[Dict[str, Any]]:
        """
        向 MoviePilot 框架注册定时服务。
        只注册日志清理服务，确保定时任务只执行日志清理。
        """
        if self._enabled and self._auto_clear_log and self._cron_schedule:
            try:
                if str(self._cron_schedule).strip().count(" ") == 4:
                    logger.info(f"【飞牛影视调度器】向框架注册日志清理定时服务，Cron表达式: '{self._cron_schedule}'")
                    return [{
                        "id": "fnmvscheduler2_clear_log",
                        "name": "飞牛影视调度器日志清理服务",
                        "trigger": CronTrigger.from_crontab(self._cron_schedule, timezone=settings.TZ),
                        "func": self.clear_log_service,
                        "kwargs": {}
                    }]
                else:
                    logger.error(f"【飞牛影视调度器】Cron表达式 '{self._cron_schedule}' 格式不正确，定时服务注册失败。")
            except Exception as e:
                logger.error(f"【飞牛影视调度器】注册定时服务失败：{e}", exc_info=True)
        return []


    def _log_plugin_status_recurring(self):
        """
        定期记录插件状态的日志任务。
        """
        logger.info("【飞牛影视调度器】定时任务：插件当前状态概览：")
        logger.info(f"  - 插件启用: {self._enabled}")
        logger.info(f"  - 媒体库获取测试 (run_once): {self._run_once}")
        logger.info(f"  - 获取扫描队列测试 (check_tasks_once): {self._check_tasks_once}")
        logger.info(f"  - 一次性清除日志 (clear_log_once): {self._clear_log_once}")
        logger.info(f"  - 自动清除日志 (auto_clear_log): {self._auto_clear_log}")
        logger.info(f"  - 定期日志Cron表达式: {self._cron_schedule}")
        logger.info(f"  - 定义的扫描规则: {self._parse_scan_rules()}")
        logger.info(f"  - 生效的媒体服务器: {self._selected_mediaservers if self._selected_mediaservers else '所有'}")


    def _execute_clear_log_and_reset(self):
        """
        执行一次性的“清除日志”并自动关闭开关。
        """
        try:
            # 清空主日志文件
            main_log_file_path = log_settings.LOG_PATH / "plugins" / "fnmvscheduler2.log"
            if main_log_file_path.exists():
                with open(main_log_file_path, 'w', encoding='utf-8') as f:
                    f.truncate(0)
                logger.info(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 已清空。")
            else:
                logger.warning(f"【飞牛影视调度器】主日志文件 '{main_log_file_path}' 不存在，无需清空。")

            # 删除备份日志文件
            log_dir = log_settings.LOG_PATH / "plugins"
            if log_dir.exists() and log_dir.is_dir():
                for file in os.listdir(log_dir):
                    if file.startswith("fnmvscheduler2.log.") and file.endswith(tuple(str(i) for i in range(10))): # 匹配 .N 结尾的备份文件
                        backup_file_path = log_dir / file
                        os.remove(backup_file_path)
                        logger.info(f"【飞牛影视调度器】已删除备份日志文件: '{backup_file_path}'")
            
        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行清除日志时发生错误: {e}")
        finally:
            self._clear_log_once = False
            self.update_config({
                "enabled": self._enabled,
                "run_once": self._run_once,
                "scan_rules": self._scan_rules,
                "selected_mediaservers": self._selected_mediaservers,
                "check_tasks_once": self._check_tasks_once,
                "clear_log_once": False,
                "auto_clear_log": self._auto_clear_log,
                "cron_schedule": self._cron_schedule,
                "precision_scan_enabled": self._precision_scan_enabled,
                "precision_scan_notify": self._precision_scan_notify,
                "precision_scan_msgtype": self._precision_scan_msgtype
                            })
            logger.info("【飞牛影视调度器】'清除日志' 选项已重置为 False。")


    def _ensure_scheduler_running(self):
        """
        一个辅助方法，确保调度器在需要时已经启动。
        """
        if self._task_scheduler and not self._task_scheduler.running:
            self._task_scheduler.start()
            logger.info("【飞牛影视调度器】事件触发，按需启动内部任务调度器。")

    def _parse_scan_rules(self) -> List[Dict[str, str]]:
        """解析用户输入的扫描规则"""
        rules = []
        if not self._scan_rules:
            return rules
            
        lines = self._scan_rules.strip().split('\n')
        for i, line in enumerate(lines):
            line = line.strip()
            if not line or line.startswith('#'):
                continue
                
            parts = line.split('#')
            if len(parts) == 3:
                path = parts[0].strip()
                library_name = parts[1].strip()
                mode = parts[2].strip()
                
                if path and library_name and mode in ['本地', '网盘']:
                    rules.append({
                        'path': path,
                        'library_name': library_name,
                        'mode': mode
                    })
                else:
                    logger.warning(f"【飞牛影视调度器】规则格式错误，已跳过第 {i+1} 行: {line}")
            else:
                logger.warning(f"【飞牛影视调度器】规则格式错误（需要3个'#'分隔的部分），已跳过第 {i+1} 行: {line}")
        
        return rules

    def _execute_check_and_reset(self):
        """
        执行一次性的“获取扫描队列测试”并自动关闭开关。
        """
        try:
            logger.info("【飞牛影视调度器】开始检查所有已配置飞牛服务器的正在运行任务...")
            mediaserver_helper = MediaServerHelper()
            all_configs = mediaserver_helper.get_configs()
            
            checked_any = False
            for config in all_configs.values():
                if config.type != 'trimemedia':
                    continue
                
                checked_any = True
                logger.info(f"--- 正在检查服务器: {config.name} ---")
                host = config.config.get("host")
                username = config.config.get("username")
                password = config.config.get("password")

                # 使用TokenManager获取token
                token, api, base_url = self._token_manager.get_token(host, username, password)

                if token:
                    session = self._token_manager.get_session(host, username)
                    tasks = self._get_running_tasks(session, base_url, token)
                    logger.info(f"【飞牛影视调度器】服务器 '{config.name}' 的运行中任务GUID列表: {tasks if tasks else '当前无任务'}")
                    api.close()
                else:
                    logger.warning(f"【飞牛影视调度器】无法登录服务器 '{config.name}'，跳过检查。")
                    if api: api.close()
            
            if not checked_any:
                logger.warning("【飞牛影视调度器】未找到任何已配置的飞牛(trimemedia)媒体服务器以进行检查。")

        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行获取扫描队列测试时发生错误: {e}")
        finally:
            logger.info("【飞牛影视调度器】'获取扫描队列测试' 任务完成，选项已自动重置为 False。")
            self._check_tasks_once = False
            self.update_config({
                "enabled": self._enabled,
                "run_once": self._run_once,
                "scan_rules": self._scan_rules,
                "selected_mediaservers": self._selected_mediaservers,
                "check_tasks_once": False,
                "clear_log_once": self._clear_log_once,
                "auto_clear_log": self._auto_clear_log,
                "cron_schedule": self._cron_schedule,
                "precision_scan_enabled": self._precision_scan_enabled,
                "precision_scan_notify": self._precision_scan_notify,
                "precision_scan_msgtype": self._precision_scan_msgtype
            })

    
  
    def _get_media_libraries(self, session: requests.Session, base_url: str, token: str) -> List[Dict[str, Any]]:
        """
        获取媒体库列表
        """
        try:
            libraries_url = f"{base_url.rstrip('/')}/api/v1/mdb"
            headers = {"Authorization": token, "Accept": "application/json"}
            response = session.get(libraries_url, headers=headers, timeout=10)
            response.raise_for_status()
            data = response.json()
            if data and data.get("code") == 0 and "data" in data:
                return data.get("data", [])
            else:
                logger.warning(f"【飞牛影视调度器】获取媒体库列表时API返回错误: {data}")
        except Exception as e:
            logger.error(f"【飞牛影视调度器】获取媒体库列表时发生错误: {e}")
        return []

    def _scan_folder(self, session: requests.Session, base_url: str, token: str, library_id: str, folder_paths: List[str]) -> bool:
        """
        执行文件夹扫描
        """
        try:
            scan_url = f"{base_url.rstrip('/')}/api/v1/mdb/scan/{library_id}"
            headers = {"Authorization": token, "Accept": "application/json", "Content-Type": "application/json"}
            payload = {"dir_list": folder_paths}

            logger.info(f"【飞牛影视调度器】正在发起文件夹扫描请求，URL: {scan_url}")
            logger.info(f"【飞牛影视调度器】扫描文件夹: {folder_paths}")

            response = session.post(scan_url, headers=headers, json=payload, timeout=10)
            response.raise_for_status()
            data = response.json()

            if data and data.get("code") == 0:
                logger.info(f"【飞牛影视调度器】文件夹扫描请求发送成功")
                return True
            else:
                logger.warning(f"【飞牛影视调度器】文件夹扫描请求失败: {data}")
                return False
        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行文件夹扫描时发生错误: {e}")
            return False

    def _execute_and_reset(self):
        """
        执行记录逻辑并重置 '运行一次' 标志
        """
        try:
            self._log_media_libraries()
        except Exception as e:
            logger.error(f"【飞牛影视调度器】执行记录时发生错误: {e}")
        finally:
            self._run_once = False
            self.update_config({
                "enabled": self._enabled,
                "run_once": self._run_once,
                "scan_rules": self._scan_rules,
                "check_tasks_once": self._check_tasks_once,
                "selected_mediaservers": self._selected_mediaservers,
                "clear_log_once": self._clear_log_once,
                "auto_clear_log": self._auto_clear_log,
                "cron_schedule": self._cron_schedule,
                "precision_scan_enabled": self._precision_scan_enabled,
                "precision_scan_notify": self._precision_scan_notify,
                "precision_scan_msgtype": self._precision_scan_msgtype
                            })
            logger.info("【飞牛影视调度器】'媒体库获取测试' 选项已重置为 False。")

    
    def _get_running_tasks(self, session: requests.Session, base_url: str, token: str) -> List[str]:
        try:
            task_url = f"{base_url.rstrip('/')}/api/v1/task/running"
            headers = {"Authorization": token, "Accept": "application/json"}
            logger.debug(f"【飞牛影视调度器】正在请求运行中的任务列表，URL: {task_url}")
            response = session.get(task_url, headers=headers, timeout=10)
            response.raise_for_status()
            data = response.json()
            if data and data.get("code") == 0 and "data" in data:
                tasks = data.get("data", [])
                running_guids = list(set(task.get("guid") for task in tasks if task.get("guid")))
                logger.debug(f"【飞牛影视调度器】当前正在运行的扫描任务GUID: {running_guids if running_guids else '无'}")
                return running_guids
            else:
                logger.warning(f"【飞牛影视调度器】获取任务列表时API返回错误: {data}")
        except Exception as e:
            # 非核心路径，失败时降级返回空列表，不阻断主流程
            logger.warning(f"【飞牛影视调度器】获取正在运行的任务列表时发生网络或解析错误: {e}")
        return []

    @eventmanager.register(EventType.TransferComplete)
    def handle_transfer_complete(self, event: Event):
        if not self._enabled: return
        
        logger.debug(f"【飞牛影视调度器】收到原始转移完成事件: {event.event_data}")

        self._ensure_scheduler_running()
        
        if not self._scan_lock.acquire(blocking=False):
            logger.debug("【飞牛影视调度器】事件处理中，跳过重复触发。")
            return
        try:
            transfer_info: Optional[TransferInfo] = event.event_data.get("transferinfo")
            target_diritem: Optional[FileItem] = getattr(transfer_info, 'target_diritem', None)
            target_item = getattr(transfer_info, 'target_item', None)

            if not (target_item and hasattr(target_item, 'path') and target_item.path): return

            logger.info(f"【飞牛影视调度器】接收到转移完成事件，完整文件路径: {target_item.path}")

            if not isinstance(target_item.path, (str, Path)): return

            # 提取倒数第二级目录路径
            try:
                original_file_path = str(target_item.path)
                path_parts = original_file_path.strip('/').split('/')

                if len(path_parts) < 2:
                    normalized_target_path = os.path.normpath(original_file_path)
                else:
                    # 取倒数第二级及之前的所有部分
                    second_level_parent_parts = path_parts[:-1]
                    extracted_path = '/' + '/'.join(second_level_parent_parts) + '/'
                    normalized_target_path = os.path.normpath(extracted_path)

                    logger.debug(f"【飞牛影视调度器】路径提取: 原始文件路径 '{original_file_path}' -> 识别目录 '{extracted_path}'")

            except Exception as e:
                logger.warning(f"【飞牛影视调度器】提取倒数第二级路径时出错: {e}，使用原始路径")
                normalized_target_path = os.path.normpath(str(target_item.path))

            scan_rules = self._parse_scan_rules()
            if not scan_rules:
                logger.debug("【飞牛影视调度器】未配置任何扫描规则，跳过处理。")
                return

            mediaserver_helper = MediaServerHelper()
            all_services = mediaserver_helper.get_services()
            all_configs = mediaserver_helper.get_configs()
            if not all_services: return

            matched = False
            for rule in scan_rules:
                normalized_rule_path = os.path.normpath(rule['path'])
                
                if normalized_target_path.startswith(normalized_rule_path):
                    logger.info(f"【飞牛影视调度器】路径 '{normalized_target_path}' 匹配到规则: {rule['path']} -> {rule['library_name']} ({rule['mode']}模式)")
                    
                    found_lib, found_config = None, None
                    for name, service_info in all_services.items():
                        if str(service_info.type) != 'trimemedia': continue
                        
                        libraries = service_info.instance.get_librarys()
                        for lib in libraries:
                            if lib.name == rule['library_name']:
                                found_lib = lib
                                found_config = all_configs.get(name)
                                break
                        if found_lib: break
                            
                    if found_lib and found_config:
                        # 优先使用精确扫描（如果启用）
                        if self._precision_scan_enabled:
                            logger.debug(f"【飞牛影视调度器】精确扫描已启用，使用精确扫描模式处理媒体库扫描")
                            self._handle_precision_scan_request(found_lib, found_config, normalized_target_path)
                        elif rule['mode'] == '网盘':
                            self._handle_cloud_scan_request(found_lib, found_config)
                        elif rule['mode'] == '本地':
                            self._handle_local_scan_request(found_lib, found_config)
                        else:
                            logger.warning(f"【飞牛影视调度器】规则中定义了未知的模式: '{rule['mode']}'")

                        matched = True
                        break
                    else:
                        logger.warning(f"【飞牛影视调度器】规则匹配成功，但在已配置的飞牛服务器中未找到名为 '{rule['library_name']}' 的媒体库。")

            if not matched:
                logger.info(f"【飞牛影视调度器】路径 '{normalized_target_path}' 未匹配到任何扫描规则。")
        finally:
            self._scan_lock.release()

    def _handle_local_scan_request(self, lib: MediaServerLibrary, feiniu_config: MediaServerConf):
        debounce_job_id = f"debounce_scan_local_{lib.id}"
        run_time = datetime.now() + timedelta(minutes=1)

        if self._task_scheduler.get_job(debounce_job_id):
            self._task_scheduler.reschedule_job(debounce_job_id, trigger='date', run_date=run_time)
            logger.info(f"【飞牛影视调度器-本地模式】检测到媒体库 '{lib.name}' 的新请求，重置1分钟防抖计时器。")
        else:
            logger.info(f"【飞牛影视调度器-本地模式】媒体库 '{lib.name}' 收到扫描请求，启动1分钟防抖等待。")
            self._task_scheduler.add_job(
                self._after_local_debounce, 'date', run_date=run_time,
                args=[lib, feiniu_config], id=debounce_job_id, name=f"Debounce Local Scan for {lib.name}", replace_existing=True)

    def _get_total_pending_paths_count(self) -> int:
        """获取所有媒体库的待扫描路径总数"""
        return sum(req.get_path_count() for req in self._library_scan_requests.values())

    def _handle_precision_scan_request(self, lib: MediaServerLibrary, feiniu_config: MediaServerConf, folder_path: str):
        """
        处理精确扫描请求，支持多路径收集和去重，带2分钟防抖、3分钟重试循环和2分钟静默等待
        """
        # 获取或创建媒体库扫描请求管理器
        if lib.id not in self._library_scan_requests:
            self._library_scan_requests[lib.id] = Fnmvscheduler2.LibraryScanRequest(lib.id, lib.name)

        library_request = self._library_scan_requests[lib.id]

        # 添加路径到请求管理器
        is_new_path = library_request.add_path(folder_path)

        if is_new_path:
            current_lib_count = library_request.get_path_count()
            total_count = self._get_total_pending_paths_count()
            logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 添加新的扫描路径: {folder_path}")
            logger.info(f"【飞牛影视调度器-精确扫描】待扫描路径: 本库 {current_lib_count} 个，全部 {total_count} 个")
        else:
            logger.debug(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 收到重复的扫描路径: {folder_path}")

        # 任务ID
        debounce_job_id = library_request.debounce_job_id
        retry_job_id = f"retry_precision_scan_{lib.id}"
        final_scan_job_id = f"final_precision_scan_{lib.id}"

        # 移除可能存在的重试检查任务
        try:
            if self._task_scheduler.get_job(retry_job_id):
                self._task_scheduler.remove_job(retry_job_id)
                logger.info(f"【飞牛影视调度器-精确扫描】检测到媒体库 '{lib.name}' 的新事件，中断了正在进行的3分钟重试检查。")
        except JobLookupError: pass

        # 移除可能存在的静默等待任务
        try:
            if self._task_scheduler.get_job(final_scan_job_id):
                self._task_scheduler.remove_job(final_scan_job_id)
                logger.info(f"【飞牛影视调度器-精确扫描】检测到媒体库 '{lib.name}' 的新事件，中断了正在进行的2分钟静默等待。")
        except JobLookupError: pass

        # 创建或重置防抖任务
        run_time = datetime.now() + timedelta(minutes=2)
        current_lib_count = library_request.get_path_count()
        total_count = self._get_total_pending_paths_count()

        if self._task_scheduler.get_job(debounce_job_id):
            self._task_scheduler.reschedule_job(debounce_job_id, trigger='date', run_date=run_time)
            logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 收到新路径，重置2分钟防抖计时器（本库 {current_lib_count} 个，全部 {total_count} 个）")
        else:
            logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 收到精确扫描请求，启动2分钟防抖等待（本库 {current_lib_count} 个，全部 {total_count} 个）")
            self._task_scheduler.add_job(
                self._after_precision_debounce_check, 'date', run_date=run_time,
                args=[lib, feiniu_config], id=debounce_job_id, name=f"Debounce Precision Scan for {lib.name}", replace_existing=True)

    def _after_precision_debounce_check(self, lib: MediaServerLibrary, feiniu_config: MediaServerConf):
        """
        精确扫描2分钟防抖结束后的检查逻辑
        """
        logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 的2分钟防抖期结束，开始检查当前扫描状态...")

        host = feiniu_config.config.get("host")
        username = feiniu_config.config.get("username")
        password = feiniu_config.config.get("password")

        # 使用TokenManager获取token
        token, api, base_url = self._token_manager.get_token(host, username, password)

        if not token:
            logger.error(f"【飞牛影视调度器-精确扫描】无法登录飞牛服务器 '{feiniu_config.name}'，扫描任务中止。")
            return

        session = self._token_manager.get_session(host, username)
        is_scanning = False
        try:
            if lib.id in self._get_running_tasks(session, base_url, token):
                is_scanning = True
        finally:
            api.close()

        if is_scanning:
            logger.info(f"【飞牛影视调度器-精确扫描】检测到媒体库 '{lib.name}' 正在扫描中。启动3分钟后的重试检查。")
            retry_job_id = f"retry_precision_scan_{lib.id}"
            self._task_scheduler.add_job(
                self._retry_precision_scan_loop, 'date', run_date=datetime.now() + timedelta(minutes=3),
                args=[lib, feiniu_config], id=retry_job_id, name=f"Retry Precision Scan for {lib.name}", replace_existing=True)
        else:
            logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 当前无扫描任务。")
            self._execute_precision_scan(lib, feiniu_config)

    def _retry_precision_scan_loop(self, lib: MediaServerLibrary, feiniu_config: MediaServerConf):
        """
        精确扫描3分钟重试检查循环
        """
        logger.info(f"【飞牛影视调度器-精确扫描】正在对媒体库 '{lib.name}' 进行3分钟后的重试检查...")

        host = feiniu_config.config.get("host")
        username = feiniu_config.config.get("username")
        password = feiniu_config.config.get("password")

        # 使用TokenManager获取token
        token, api, base_url = self._token_manager.get_token(host, username, password)

        if not token:
            logger.error(f"【飞牛影视调度器-精确扫描】无法登录飞牛服务器 '{feiniu_config.name}'，重试检查中止。")
            return

        session = self._token_manager.get_session(host, username)
        is_scanning = False
        try:
            if lib.id in self._get_running_tasks(session, base_url, token):
                is_scanning = True
        finally:
            api.close()

        if is_scanning:
            logger.info(f"【飞牛影视调度器-精确扫描】媒体库 '{lib.name}' 仍在扫描中。将在3分钟后再次检查。")
            retry_job_id = f"retry_precision_scan_{lib.id}"
            self._task_scheduler.add_job(
                self._retry_precision_scan_loop, 'date', run_date=datetime.now() + timedelta(minutes=3),
                args=[lib, feiniu_config], id=retry_job_id, name=f"Retry Precision Scan for {lib.name}", replace_existing=True)
        else:
            logger.info(f"【飞牛影视调度器-精确扫描】确认媒体库 '{lib.name}' 的扫描任务已结束
