# -*- coding:utf-8 -*-
# 基于科大讯飞中文识别大模型制作的语音转文字程序，使用\键录音，自动复制结果到剪切板上，便于使用
import websocket
import datetime
import hashlib
import base64
import hmac
import json
from urllib.parse import urlencode
import time
import ssl
from wsgiref.handlers import format_date_time
from datetime import datetime
from time import mktime
import _thread as thread
import pyaudio
import keyboard
import pyperclip
import sys


RECORD_HOTKEY = "backslash"  # 设置触发热键，按住时录音
CHUNK = 1024
FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000

# 音频帧状态标识
STATUS_FIRST_FRAME = 0
STATUS_CONTINUE_FRAME = 1
STATUS_LAST_FRAME = 2

# 全局状态变量
full_result = ""
is_recording = False
ws = None
p = None
stream = None
wsParam = None


class XfIatWsParam(object):
	def __init__(self, appid, api_key, api_secret):
		self.APPID = appid
		self.APIKey = api_key
		self.APISecret = api_secret
		self.common_args = {"app_id": self.APPID}
		self.business_args = {
			"domain": "iat",
			"language": "zh_cn",
			"accent": "mandarin",
			"vinfo": 0,  # 关闭详细日志
			"vad_eos": 10000,
			"ptt": 1
		}

	def create_ws_url(self):
		url = 'wss://ws-api.xfyun.cn/v2/iat'
		now = datetime.now()
		date_str = format_date_time(mktime(now.timetuple()))

		signature_origin = (
			f"host: ws-api.xfyun.cn\n"
			f"date: {date_str}\n"
			f"GET /v2/iat HTTP/1.1"
		)

		hmac_obj = hmac.new(
			self.APISecret.encode('utf-8'),
			signature_origin.encode('utf-8'),
			digestmod=hashlib.sha256
		)
		signature = base64.b64encode(hmac_obj.digest()).decode('utf-8')

		auth_origin = (
			f'api_key="{self.APIKey}", '
			f'algorithm="hmac-sha256", '
			f'headers="host date request-line", '
			f'signature="{signature}"'
		)
		authorization = base64.b64encode(auth_origin.encode('utf-8')).decode('utf-8')

		params = {
			"authorization": authorization,
			"date": date_str,
			"host": "ws-api.xfyun.cn"
		}
		return f"{url}?{urlencode(params)}"


def on_message(ws, message):
	global full_result
	try:
		resp = json.loads(message)
		if resp.get("code") != 0:
			print(f"识别错误 [SID:{resp.get('sid')}]：{resp.get('message')}（错误码：{resp.get('code')}）")
			return

		result_data = resp.get("data", {}).get("result", {}).get("ws", [])
		current_segment = ""
		for ws_item in result_data:
			for cw_item in ws_item.get("cw", []):
				current_segment += cw_item.get("w", "")

		if current_segment:
			full_result += current_segment
			print(current_segment, end='', flush=True)  # 实时输出，不换行

	except json.JSONDecodeError:
		print("消息格式错误：无法解析API返回数据")
	except Exception as e:
		print(f"结果解析异常：{str(e)}")


def on_error(ws, error):

	if is_recording:
		print(f"\n连接错误：{str(error)}")


def on_close(ws, close_status_code, close_msg):
	print(f"\n连接已关闭（状态码：{close_status_code}，消息：{close_msg}）")
	pass


def on_open_ws(ws):
	"""WebSocket连接建立后，开始发送音频数据"""
	global wsParam

	def send_audio():
		global is_recording, stream
		status = STATUS_FIRST_FRAME
		while is_recording:
			try:
				audio_data = stream.read(CHUNK)
			except IOError as e:

				continue

			if not audio_data:
				continue

			send_data = {}
			if status == STATUS_FIRST_FRAME:
				send_data = {
					"common": wsParam.common_args,
					"business": wsParam.business_args,
					"data": {
						"status": 0,
						"format": f"audio/L16;rate={RATE}",
						"audio": base64.b64encode(audio_data).decode('utf-8'),
						"encoding": "raw"
					}
				}
				status = STATUS_CONTINUE_FRAME
			elif status == STATUS_CONTINUE_FRAME:
				send_data = {
					"data": {
						"status": 1,
						"format": f"audio/L16;rate={RATE}",
						"audio": base64.b64encode(audio_data).decode('utf-8'),
						"encoding": "raw"
					}
				}

			if send_data:
				ws.send(json.dumps(send_data))

			time.sleep(0.04)  # 控制发送频率

	thread.start_new_thread(send_audio, ())


def start_recording():
	"""热键按下时触发：开始录音"""
	global is_recording, full_result, ws, p, stream, wsParam

	if is_recording:
		return  # 防止重复触发

	print("\n 开始录音...")
	is_recording = True
	full_result = ""

	# 初始化
	p = pyaudio.PyAudio()
	stream = p.open(
		format=FORMAT,
		channels=CHANNELS,
		rate=RATE,
		input=True,
		frames_per_buffer=CHUNK,
		input_device_index=None
	)

	# 初始化WebSocket连接参数
	wsParam = XfIatWsParam(APP_ID, API_KEY, API_SECRET)
	websocket.enableTrace(False)
	wsUrl = wsParam.create_ws_url()

	ws = websocket.WebSocketApp(
		wsUrl,
		on_message=on_message,
		on_error=on_error,
		on_close=on_close,
		on_open=on_open_ws
	)

	# 修正错误：在新线程中运行WebSocket循环，并正确传递sslopt参数
	def run_ws_forever():
		ws.run_forever(sslopt={"cert_reqs": ssl.CERT_NONE})

	thread.start_new_thread(run_ws_forever, ())


def stop_recording():
	"""松开热键停止录音"""
	global is_recording, ws, p, stream

	if not is_recording:
		return

	print("\n录音已停止，正在处理结果...")
	is_recording = False

	# 发送最后一帧，通知API录音结束
	if ws and ws.sock and ws.sock.connected:
		send_data = {
			"data": {
				"status": 2,
				"format": f"audio/L16;rate={RATE}",
				"audio": base64.b64encode(b'').decode('utf-8'),
				"encoding": "raw"
			}
		}
		ws.send(json.dumps(send_data))
		time.sleep(0.5)  # 等待最终结果返回
		ws.close()

	# 清理音频资源
	if stream:
		stream.stop_stream()
		stream.close()
	if p:
		p.terminate()

	# 将结果复制到剪贴板
	if full_result:
		pyperclip.copy(full_result)
		print(f"识别完成！：\n\"{full_result}\"")
	else:
		print("未识别到有效语音。")


from config import APP_ID, API_KEY, API_SECRET
if __name__ == "__main__":

	print("语音转写工具已在后台运行...")
	print(f"   - 按住【{RECORD_HOTKEY}键（\\）】开始录音")
	print(f"   - 松开【{RECORD_HOTKEY}键（\\）】停止录音并自动复制结果")
	print(f"   - 按【Ctrl+C】退出程序")

	# 注册热键：按下时开始，释放时停止
	keyboard.on_press_key(RECORD_HOTKEY, lambda _: start_recording())
	keyboard.on_release_key(RECORD_HOTKEY, lambda _: stop_recording())

	# 保持程序在前台运行，等待热键触发
	try:
		while True:
			time.sleep(1)
	except KeyboardInterrupt:
		print("\n程序已退出。")
		keyboard.unhook_all()
		sys.exit()