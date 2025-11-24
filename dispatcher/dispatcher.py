import json
import os
import threading
import time
import requests
import pathlib
import queue
import shutil
import tempfile
import subprocess
from datetime import datetime

from runner.submission import SubmissionRunner
from . import job, file_manager, config
from .exception import *
from .meta import Meta
from .constant import Language
from .utils import logger


class Dispatcher(threading.Thread):

    def __init__(
        self,
        dispatcher_config='.config/dispatcher.json',
        submission_config='.config/submission.json',
    ):
        super().__init__()
        self.testing = False
        # read config
        d_config = {}
        if os.path.exists(dispatcher_config):
            with open(dispatcher_config) as f:
                d_config = json.load(f)
        # flag to decided whether the thread should run
        self.do_run = True
        # submission location
        self.SUBMISSION_DIR = config.SUBMISSION_DIR
        # task queue
        # type Queue[Tuple[submission_id, task_no]]
        self.MAX_TASK_COUNT = d_config.get('QUEUE_SIZE', 16)
        self.queue = queue.Queue(self.MAX_TASK_COUNT)
        # task result
        # type: Dict[submission_id, Tuple[submission_info, List[result]]]
        self.result = {}
        # threading locks for each submission
        self.locks = {}
        self.compile_locks = {}
        self.compile_results = {}
        # manage containers
        self.MAX_CONTAINER_SIZE = d_config.get('MAX_CONTAINER_NUMBER', 8)
        self.container_count_lock = threading.Lock()
        self.container_count = 0
        # read cwd and language config from submission runner config
        with open(submission_config) as f:
            s_config = json.load(f)
            self.submission_runner_cwd = pathlib.Path(s_config['working_dir'])
            # optional languages config for dynamic language handling
            self.languages = s_config.get('languages', {})
            # build id -> language key mapping
            self.lang_by_id = {}
            for lang_name, lang_conf in self.languages.items():
                if 'id' in lang_conf:
                    self.lang_by_id[int(lang_conf['id'])] = lang_name
        self.timeout = 300
        self.created_at = {}

    def compile_need(self, lang):
        """Return True if the given language needs compilation."""
        # string language key, e.g. 'c11', 'cpp17', 'python3'
        if isinstance(lang, str):
            conf = self.languages.get(lang, {})
            if 'compile' in conf:
                return bool(conf['compile'])
            # fallback to legacy behaviour
            return lang in {'c11', 'cpp17'}
        # Language enum or integer id
        try:
            lang_id = int(lang)
        except Exception:
            return False
        # if we have mapping from id to language key, use it
        if self.lang_by_id:
            name = self.lang_by_id.get(lang_id)
            if name is None:
                return False
            conf = self.languages.get(name, {})
            if 'compile' in conf:
                return bool(conf['compile'])
        # fallback to enum-based rule
        try:
            return Language(lang_id) in {Language.C, Language.CPP}
        except ValueError:
            return False

    def contains(self, submission_id: str):
        return submission_id in self.result

    def inc_container(self):
        with self.container_count_lock:
            self.container_count += 1

    def dec_container(self):
        with self.container_count_lock:
            self.container_count -= 1

    def is_timed_out(self, submission_id: str):
        if not self.contains(submission_id):
            return False
        return (datetime.now() -
                self.created_at[submission_id]).seconds > self.timeout

    def prepare_submission_dir(self, submission_id: str):
        '''
        move submissions from submission_runner_cwd to SUBMISSION_DIR
        '''
        logger().debug(f'prepare submission {submission_id} folder.')
        # source path
        src = self.submission_runner_cwd / submission_id
        # target path
        trg = self.SUBMISSION_DIR / submission_id
        tmp = self.SUBMISSION_DIR / f'{submission_id}.tmp'
        # check target path
        if trg.exists():
            raise ValueError(f'target path {trg} exist')
        # check temp path
        if tmp.exists():
            # remove tmp first
            shutil.rmtree(tmp, ignore_errors=True)
        # move
        shutil.move(str(src), str(tmp))
        shutil.move(str(tmp), str(trg))
        logger().debug(f'submission {submission_id} folder prepare done.')

    def is_job_done(self, submission_id: str):
        '''
        check whether all the jobs assigned to this submission is done.
        that is, all cases have at least one result.
        '''
        if not self.contains(submission_id):
            # no such submission
            raise SubmissionIdNotFoundError(
                f'check on a non existed submission {submission_id}', )
        _, results = self.result[submission_id]
        return all(results.values())

    def handle(self, submission_id: str):
        '''
        handle a submission, save its config and push into task queue
        '''
        logger().info(f'receive submission {submission_id}.')
        submission_path = self.SUBMISSION_DIR / submission_id
        # check whether the submission directory exist
        if not submission_path.exists():
            raise FileNotFoundError(
                f'submission id: {submission_id} file not found.')
        elif not submission_path.is_dir():
            raise NotADirectoryError(f'{submission_path} is not a directory')
        # duplicated
        if self.contains(submission_id):
            raise DuplicatedSubmissionIdError(
                f'duplicated submission id {submission_id}.')
        # read submission meta
        with (submission_path / 'meta.json').open() as f:
            submission_config = Meta.parse_obj(json.load(f))

        # normalize language value to language key if possible
        lang_value = submission_config.language
        lang_key = lang_value
        try:
            lang_id = int(lang_value)
        except Exception:
            lang_id = None
        if isinstance(lang_value, str):
            lang_key = lang_value
        elif lang_id is not None and self.lang_by_id:
            # map enum/int id to language key, e.g. 0 -> 'c11'
            lang_key = self.lang_by_id.get(lang_id, lang_value)
        submission_config.language = lang_key

        # assign submission context
        task_content = {}
        self.result[submission_id] = (submission_config, task_content)
        self.locks[submission_id] = threading.Lock()
        self.compile_locks[submission_id] = threading.Lock()
        self.created_at[submission_id] = datetime.now()

        logger().debug(f'current submissions: {[*self.result.keys()]}')
        try:
            # enqueue compile job if needed
            if self.compile_need(submission_config.language):
                self.queue.put_nowait(job.Compile(submission_id=submission_id))

            # compile Special Judge (SPJ) program if exists
            spj_filename = getattr(submission_config, 'spj', None)
            if spj_filename:
                spj_path = submission_path / 'testcase' / spj_filename
                if not spj_path.exists():
                    raise FileNotFoundError(
                        f"Special judge file {spj_filename} not found.")
                spj_ext = spj_path.suffix.lower()
                if spj_ext in ['.c', '.cpp']:
                    compiler = 'gcc' if spj_ext == '.c' else 'g++'
                    image_key = 'c11' if spj_ext == '.c' else 'cpp17'
                    image_name = self.languages.get(image_key, {}).get(
                        'image', 'noj-c-cpp')
                    cmd = [
                        'docker', 'run', '--rm',
                        '-v', f"{(submission_path / 'testcase').absolute()}:/work",
                        '-w', '/work',
                        image_name,
                        compiler, spj_filename, '-O2', '-o', 'spj'
                    ]
                    result = subprocess.run(cmd, capture_output=True)
                    if result.returncode != 0:
                        logger().error(
                            f"SPJ compile failed: {result.stderr.decode(errors='ignore')}")
                        self.release(submission_id)
                        raise RuntimeError(
                            f'Special Judge compile failed for submission {submission_id}.')
                # for other languages (e.g. .py), no compile needed

            # enqueue all testcases for execution
            for i, task in enumerate(submission_config.tasks):
                for j in range(task.caseCount):
                    case_no = f'{i:02d}{j:02d}'
                    task_content[case_no] = None
                    _job = job.Execute(
                        submission_id=submission_id,
                        task_id=i,
                        case_id=j,
                    )
                    self.queue.put_nowait(_job)
        except queue.Full as e:
            self.release(submission_id)
            raise e

    def release(self, submission_id: str):
        '''
        Release variable about submission
        '''
        for v in (
                self.result,
                self.compile_locks,
                self.compile_results,
                self.locks,
        ):
            try:
                del v[submission_id]
            except KeyError:
                continue

    def run(self):
        self.do_run = True
        logger().debug('start dispatcher loop')
        while True:
            # end the loop
            if not self.do_run:
                logger().debug('exit dispatcher loop')
                break
            # no testcase need to be run
            if self.queue.empty():
                time.sleep(1)
                continue
            # no space for new cotainer now
            if self.container_count >= self.MAX_CONTAINER_SIZE:
                time.sleep(1)
                continue
            # get a case
            _job = self.queue.get()
            submission_id = _job.submission_id
            # if a submission was discarded, it will not appear in the `self.result`
            if not self.contains(submission_id):
                logger().info(f'discarded submission [id={submission_id}]')
                continue
            if self.is_timed_out(submission_id):
                logger().info(f'submission timed out [id={submission_id}]')
                continue
            # get task info
            submission_config, _ = self.result[submission_id]
            # this testdata was not well prepared
            if not (self.SUBMISSION_DIR / submission_id).exists():
                logger().info(f'prepare submission {submission_id} testdata')
                self.prepare_submission_dir(submission_id)
            # if this submission needs compile and it haven't been compiled
            if isinstance(_job, job.Compile):
                logger().info(f'start compile thread {submission_id}')
                threading.Thread(
                    target=self.compile,
                    args=(
                        submission_id,
                        submission_config.language,
                    ),
                ).start()
            # if this submission needs compile and it haven't finished
            elif self.compile_need(submission_config.language) \
                    and self.compile_results.get(submission_id) is None:
                self.queue.put(_job)
            else:
                task_info = submission_config.tasks[_job.task_id]
                case_no = f'{_job.task_id:02d}{_job.case_id:02d}'
                logger().info(
                    f'create container [task={submission_id}/{case_no}]')
                logger().debug(f'task info: {task_info}')
                # output path should be the container path
                base_path = self.SUBMISSION_DIR / submission_id / 'testcase'
                out_path = str((base_path / f'{case_no}.out').absolute())
                base_path = self.submission_runner_cwd / submission_id / 'testcase'
                in_path = str((base_path / f'{case_no}.in').absolute())
                # debug log
                logger().debug('in path: ' + in_path)
                logger().debug('out path: ' + out_path)
                # assign a new runner
                threading.Thread(
                    target=self.create_container,
                    args=(
                        submission_id,
                        case_no,
                        task_info.memoryLimit,
                        task_info.timeLimit,
                        in_path,
                        out_path,
                        submission_config.language,
                    ),
                ).start()

    def stop(self):
        self.do_run = False

    def compile(
        self,
        submission_id: str,
        lang,
    ):
        # another thread is compiling this submission, bye
        if self.compile_locks[submission_id].locked():
            logger().error(
                f'start a compile thread on locked submission {submission_id}')
            return
        # this submission should not be compiled!
        if not self.compile_need(lang):
            logger().warning(
                f'try to compile submission {submission_id}'
                f' with language {lang}', )
            return
        # compile this submission. don't forget to acquire the lock
        with self.compile_locks[submission_id]:
            logger().info(f'start compiling {submission_id}')
            # decide language key for SubmissionRunner
            lang_key = None
            if isinstance(lang, str):
                lang_key = lang
            else:
                try:
                    lang_id = int(lang)
                except Exception:
                    lang_id = None
                if lang_id is not None:
                    if self.lang_by_id:
                        lang_key = self.lang_by_id.get(lang_id)
                    else:
                        mapping = ['c11', 'cpp17', 'python3']
                        if 0 <= lang_id < len(mapping):
                            lang_key = mapping[lang_id]
            if not lang_key:
                logger().error(f'Unknown language {lang} for compile.')
                return
            res = SubmissionRunner(
                submission_id=submission_id,
                time_limit=-1,
                mem_limit=-1,
                testdata_input_path='',
                testdata_output_path='',
                lang=lang_key,
            ).compile()
            self.compile_results[submission_id] = res
            logger().debug(f'finish compiling, get status {res["Status"]}')

    def create_container(
        self,
        submission_id: str,
        case_no: str,
        mem_limit: int,
        time_limit: int,
        case_in_path: str,
        case_out_path: str,
        lang,
    ):
        # decide language key for SubmissionRunner
        lang_key = None
        if isinstance(lang, str):
            lang_key = lang
        else:
            try:
                lang_id = int(lang)
            except Exception:
                lang_id = None
            if lang_id is not None:
                if self.lang_by_id:
                    lang_key = self.lang_by_id.get(lang_id)
                else:
                    mapping = ['c11', 'cpp17', 'python3']
                    if 0 <= lang_id < len(mapping):
                        lang_key = mapping[lang_id]
        if not lang_key:
            logger().error(f'Unknown language {lang} for create_container.')
            return
        submission_config = self.result[submission_id][0]
        runner = SubmissionRunner(
            submission_id,
            time_limit,
            mem_limit,
            case_in_path,
            case_out_path,
            special_judge=bool(getattr(submission_config, 'spj', None)),
            lang=lang_key,
        )
        res = self.extract_compile_result(submission_id, lang)
        # Execute if compile successfully
        if res['Status'] != 'CE':
            try:
                self.inc_container()
                res = runner.run()
            finally:
                self.dec_container()
        logger().info(f'finish task {submission_id}/{case_no}')
        with self.locks[submission_id]:
            self.on_case_complete(
                submission_id=submission_id,
                case_no=case_no,
                stdout=res.get('Stdout', ''),
                stderr=res.get('Stderr', ''),
                exit_code=res.get('DockerExitCode', -1),
                exec_time=res.get('Duration', -1),
                mem_usage=res.get('MemUsage', -1),
                prob_status=res['Status'],
            )

    def extract_compile_result(self, submission_id: str, lang: Language):
        '''
        Get compile result for specific submission. If the language does
        not need to be compiled, return a AC result.
        '''
        try:
            return self.compile_results[submission_id]
        except KeyError:
            status = 'CE' if self.compile_need(lang) else 'AC'
            return {'Status': status}

    def on_case_complete(
        self,
        submission_id: str,
        case_no: str,
        stdout: str,
        stderr: str,
        exit_code: int,
        exec_time: int,
        mem_usage: int,
        prob_status: str,
    ):
        # if id not exists
        if submission_id not in self.result:
            raise SubmissionIdNotFoundError(
                f'Unexisted id {submission_id} recieved')
        # update case result
        _, results = self.result[submission_id]
        if case_no not in results:
            raise ValueError(f'{submission_id}/{case_no} not found.')
        results[case_no] = {
            'stdout': stdout,
            'stderr': stderr,
            'exitCode': exit_code,
            'execTime': exec_time,
            'memoryUsage': mem_usage,
            'status': prob_status
        }
        # check completion
        _results = [k for k, v in results.items() if not v]
        logger().debug(f'tasks wait for judge: {_results}')
        if all(results.values()):
            self.on_submission_complete(submission_id)

    def on_submission_complete(self, submission_id: str):
        if not self.contains(submission_id):
            raise SubmissionIdNotFoundError(f'{submission_id} not found!')
        if self.testing:
            logger().info(
                f'skip submission post processing in testing [submission_id={submission_id}]'
            )
            return True
        submission_config, results = self.result[submission_id]
        # parse results into nested dict: {task_no: {case_no: result_dict}}
        submission_result = {}
        for no, r in results.items():
            task_no = int(no[:2])
            case_no = int(no[2:])
            if task_no not in submission_result:
                submission_result[task_no] = {}
            submission_result[task_no][case_no] = r
        # convert to list and check order
        for task_no, cases in submission_result.items():
            assert [*cases.keys()] == [*range(len(cases))]
            submission_result[task_no] = [*cases.values()]
        assert [*submission_result.keys()] == [*range(len(submission_result))]
        submission_result = [*submission_result.values()]
        # calculate partial scores for each task
        total_score = 0
        tasks_score = []
        for t_idx, cases in enumerate(submission_result):
            # a task is considered passed only if all cases are AC
            task_pass = all(case.get('status') == 'AC' for case in cases)
            try:
                task_score_val = int(submission_config.tasks[t_idx].taskScore)
            except Exception:
                task_score_val = 0
            score = task_score_val if task_pass else 0
            tasks_score.append(score)
            total_score += score
        # post data
        with tempfile.NamedTemporaryFile("w") as tmpf:
            submission_data = {
                'tasks': submission_result,
                'tasks_score': tasks_score,
                'score': total_score,
                'token': config.SANDBOX_TOKEN,
            }
            # write payload to file
            json.dump(submission_data, tmpf)
            tmpf.flush()
            # release resources
            del submission_data
            self.release(submission_id)

            logger().info(f'send to BE [submission_id={submission_id}]')
            # open in binary mode as requests needs a binary stream
            with open(tmpf.name, "rb") as payload:
                resp = requests.put(
                    f'{config.BACKEND_API}/submission/{submission_id}/complete',
                    data=payload,
                    headers={'Content-Type': 'application/json'},
                )
        logger().debug(f'get BE response: [{resp.status_code}] {resp.text}', )
        # clear
        if resp.ok:
            file_manager.clean_data(submission_id)
        # copy to another place
        else:
            file_manager.backup_data(submission_id)