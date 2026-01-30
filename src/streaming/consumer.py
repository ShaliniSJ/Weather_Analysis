import sys
import json
import collections
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
logger = logging.getLogger("StreamConsumer")

def run_consumer(window_size=5):
    city_windows = collections.defaultdict(lambda: collections.deque(maxlen=window_size))
    
    logger.info(f"Listening for weather events (Window Size: {window_size} days)...")
    
    try:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            
            try:
                data = json.loads(line)
                
                city = data.get("city_short", data.get("city"))
                date_str = data.get("date", "")[:10]
                
                try:
                    temp = float(data.get("avgTempC", 0))
                    wind = float(data.get("windspeedKmph", 0))
                    precip = float(data.get("precipMM", 0))
                    humidity = float(data.get("humidity", 0))
                except (ValueError, TypeError):
                    continue

                if city:
                    city_windows[city].append(temp)
                    current_window = city_windows[city]
                    moving_avg = sum(current_window) / len(current_window)
                    
                    diff = temp - moving_avg
                    if diff > 2:
                        trend = f"🔺 (+{diff:.1f}°C)"
                    elif diff < -2:
                        trend = f"🔻 ({diff:.1f}°C)"
                    else:
                        trend = "➡️ (Stable)"
                        
                    conditions = []
                    if precip > 0.5:
                        conditions.append(f"🌧️ Rain ({precip}mm)")
                    if wind > 20:
                        conditions.append(f"💨 Windy ({wind}km/h)")
                    if humidity > 80:
                        conditions.append(f"💧 Humid ({humidity}%)")
                    if temp > 35:
                        conditions.append("🔥 HOT")
                    elif temp < 5:
                        conditions.append("❄️ COLD")
                        
                    cond_str = " | ".join(conditions) if conditions else "☀️ Clear"
                    
                    output = (
                        f"[{date_str}] 🏙️  {city:<10} "
                        f"🌡️  {temp:>4.1f}°C "
                        f"(Avg {moving_avg:>4.1f}°C {trend}) "
                        f"| {cond_str}"
                    )
                    sys.stderr.write(output + "\n")
                    
            except json.JSONDecodeError:
                continue
            except Exception:
                continue
                
    except KeyboardInterrupt:
        logger.info("Consumer stopped.")

if __name__ == "__main__":
    run_consumer()
