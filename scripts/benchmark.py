import time, statistics
from curl_cffi import requests
from crawler.config import PRODUCT_API_URL

ids = [1391347,
74897599,
154155413,
253117062,
130978358,
214009046,
171618108,
179970479,
139457837,
197334787,
214008432,
213678661,
138083218,
75331097,
139457787,
146457002,
178596691,
191463903,
167750518,
170337343]
times = []

with requests.Session(impersonate="chrome") as s: # Dùng session thay vì mỗi lần lại gọi lại.
    for pid in ids:
        url = PRODUCT_API_URL.format(pid)
        t0 = time.perf_counter()
        r = s.get(url, timeout=15)
        dt = time.perf_counter() - t0
        times.append(dt)
        print(pid, r.status_code, f"{dt:.3f}s")
        time.sleep(1) #nghỉ để tránh 429

times.sort()
print("trung bình:", f"{statistics.mean(times):.3f}s")
print("trung vị  :", f"{statistics.median(times):.3f}s") # ~0.07s
print("chậm nhất :", f"{times[-1]:.3f}s")