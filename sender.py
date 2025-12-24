#Code by Syed Azim (z5699071)

import sys
import socket
import time
import struct
import random
import threading
from queue import Queue, Empty

MSS = 1000
HEADER_SIZE = 6  # 2 bytes seq + 2 bytes reserved/flags + 2 bytes CRC
ISN_MAX = 65535

FLAG_ACK = 0b001
FLAG_SYN = 0b010
FLAG_FIN = 0b100

def calculate_crc16(data): # CRC calculation function # This CRC function code was inspired from "https://www.askpython.com/python/examples/crc-16-bit-manual-calculation"
    crc = 0xFFFF
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = (crc << 1) ^ 0x1021
            else:
                crc = crc << 1
            crc &= 0xFFFF
    return crc

class URPSegment:
    def __init__(self, seq_num, flags, data=b''): # URP Segment
        self.seq_num = seq_num & 0xFFFF
        self.flags = flags
        self.data = data
        self.crc = 0
    
    def pack(self): #Pack: seq(2) + reserved/flags(2) + crc(2) + data """
        reserved_flags = self.flags & 0x07
        header_no_crc = struct.pack('!HH', self.seq_num, reserved_flags)
        crc_input = header_no_crc + self.data
        self.crc = calculate_crc16(crc_input)
        header = struct.pack('!HHH', self.seq_num, reserved_flags, self.crc) # Packet
        return header + self.data
    
    @staticmethod
    def unpack(data):
        if len(data) < HEADER_SIZE:
            return None
        seq_num, reserved_flags, received_crc = struct.unpack('!HHH', data[:6]) # Extract header
        flags = reserved_flags & 0x07
        payload = data[6:]
        header_no_crc = struct.pack('!HH', seq_num, reserved_flags)
        crc_input = header_no_crc + payload
        calculated_crc = calculate_crc16(crc_input)
        if calculated_crc != received_crc:
            return None
        segment = URPSegment(seq_num, flags, payload)
        return segment
    
    def get_type(self):
        if self.flags == FLAG_SYN:
            return "SYN"
        elif self.flags == FLAG_FIN:
            return "FIN"
        elif self.flags == FLAG_ACK:
            return "ACK"
        else:
            return "DATA"

class PLCModule:
    def __init__(self, flp, rlp, fcp, rcp):
        self.flp, self.rlp, self.fcp, self.rcp = flp, rlp, fcp, rcp
    
    def process_forward(self, data):
        if random.random() < self.flp: #drop
            return None, 'drp'
        if random.random() < self.fcp: #corrupt
            data_list = bytearray(data) 
            if data_list:
                pos = random.randint(0, len(data_list) - 1)
                data_list[pos] ^= (1 << random.randint(0, 7))
            return bytes(data_list), 'cor'
        return data, 'ok'
    
    def process_reverse(self, data):
        if random.random() < self.rlp: #drop
            return None, 'drp'
        if random.random() < self.rcp: #corrupt
            data_list = bytearray(data)
            if data_list:
                pos = random.randint(0, len(data_list) - 1)
                data_list[pos] ^= (1 << random.randint(0, 7))
            return bytes(data_list), 'cor'
        return data, 'ok'

class Sender:
    def __init__(self, sender_port, receiver_port, filename, max_win, rto, flp, rlp, fcp, rcp):
        self.sender_port = sender_port
        self.receiver_port = receiver_port
        self.filename = filename
        self.max_win = max_win
        self.rto = rto / 1000.0
        self.plc = PLCModule(flp, rlp, fcp, rcp)
        
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('127.0.0.1', sender_port))
        
        self.isn = random.randint(0, ISN_MAX)
        self.next_seq = (self.isn + 1) & 0xFFFF # bitwise and operation for wrap around
        self.base = (self.isn + 1) & 0xFFFF
        
        # Thread-safe
        self.lock = threading.Lock()
        self.send_buffer = {}
        self.send_queue = Queue()
        self.ack_queue = Queue()
        self.running = False
        
        self.start_time = None

        self.stats = {
            'original_data_sent': 0,
            'total_data_sent': 0,
            'original_segments_sent': 0,
            'total_segments_sent': 0,
            'timeout_retransmissions': 0,
            'fast_retransmissions': 0,
            'duplicate_acks_received': 0,
            'corrupted_acks_discarded': 0,
            'plc_forward_dropped': 0,
            'plc_forward_corrupted': 0,
            'plc_reverse_dropped': 0,
            'plc_reverse_corrupted': 0
        }
        self.stats_lock = threading.Lock()
        
        self.ack_count = {}
        self.duplicate_ack_threshold = 3 
        
        self.log_file = open('Sender_log.txt', 'w')
        self.log_lock = threading.Lock()
    
    def get_time_ms(self): #timing function
        if self.start_time is None:
            return 0.0
        return (time.time() - self.start_time) * 1000.0
    
    def log(self, direction, status, seg_type, seq, size): #logging function 
        timestamp = self.get_time_ms()
        log_line = f"{direction} {status} {timestamp:.2f} {seg_type} {seq} {size}\n"
        with self.log_lock:
            self.log_file.write(log_line)
            self.log_file.flush()
    
    def send_segment_raw(self, segment):
        data = segment.pack() #packing
        processed, status = self.plc.process_forward(data) # forward process
        seg_type = segment.get_type()
        self.log("snd", status, seg_type, segment.seq_num, len(segment.data)) #log
        
        with self.stats_lock: # forward channell
            self.stats['total_segments_sent'] += 1
            if seg_type == "DATA":
                self.stats['total_data_sent'] += len(segment.data)
            if status == 'drp':
                self.stats['plc_forward_dropped'] += 1
            elif status == 'cor':
                self.stats['plc_forward_corrupted'] += 1

        if processed:
            self.sock.sendto(processed, ('127.0.0.1', self.receiver_port)) #Send to receiver
    
    def send_thread_func(self): #Thread 1
        while self.running:
            try:
                segment = self.send_queue.get(timeout=0.01)
                if segment is None:
                    break
                self.send_segment_raw(segment)
                
                if segment.get_type() in ["SYN", "DATA", "FIN"]:
                    with self.lock:
                        if segment.seq_num not in self.send_buffer:
                            self.send_buffer[segment.seq_num] = (segment, time.time(), 0)
            except Empty:
                continue
            except Exception as e:
                print(f"Send thread error: {e}")
                break
    
    def receive_thread_func(self): #Thread 2
        self.sock.settimeout(0.05)
        
        while self.running:
            try:
                data, _ = self.sock.recvfrom(4096)
                processed, status = self.plc.process_reverse(data)
                
                with self.stats_lock: #reverse channel 
                    if status == 'drp':
                        self.stats['plc_reverse_dropped'] += 1
                    elif status == 'cor':
                        self.stats['plc_reverse_corrupted'] += 1
                
                if processed:
                    seg = URPSegment.unpack(processed)
                    if seg: # receive okay
                        self.log("rcv", "ok", seg.get_type(), seg.seq_num, len(seg.data))
                        self.ack_queue.put(seg)
                    else:
                        with self.stats_lock: # corrupted
                            self.stats['corrupted_acks_discarded'] += 1
                        try:
                            seq_num = struct.unpack('!H', processed[:2])[0]
                            self.log("rcv", "cor", "ACK", seq_num, 0)
                        except:
                            pass
                else:
                    try: 
                        temp_seg = URPSegment.unpack(data)
                        if temp_seg: #drop
                            self.log("rcv", "drp", temp_seg.get_type(), temp_seg.seq_num, 0)
                    except:
                        pass  
            except socket.timeout:
                continue
            except Exception as e:
                if self.running:
                    print(f"Receive thread error: {e}")
                break
    
    def timer_thread_func(self): # Thread 3
        while self.running:
            
            now = time.time()
            retransmit_list = []
            
            with self.lock: #retransmit list
                for seq, (segment, timestamp, retrans_count) in list(self.send_buffer.items()):
                    if now - timestamp > self.rto:
                        retransmit_list.append((seq, segment))
            
            for seq, segment in retransmit_list: #send retransmissions
                self.send_segment_raw(segment)
                
                with self.lock:
                    if seq in self.send_buffer:
                        _, _, old_count = self.send_buffer[seq]
                        self.send_buffer[seq] = (segment, now, old_count + 1)
                
                with self.stats_lock:
                    self.stats['timeout_retransmissions'] += 1
    
    def process_ack_thread_func(self):  #Thread 4
        while self.running:
            try:
                ack = self.ack_queue.get(timeout=0.05)
                if ack is None:
                    break
                
                if ack.flags != FLAG_ACK: # wrong packet
                    continue
                
                ack_num = ack.seq_num
                
                with self.lock:
                    if ack_num in self.ack_count: #duplicate ack
                        self.ack_count[ack_num] += 1
                        with self.stats_lock:
                            self.stats['duplicate_acks_received'] += 1
                        
                        # Fast retransmit
                        if self.ack_count[ack_num] == self.duplicate_ack_threshold:
                            if self.base in self.send_buffer:
                                segment, _, retrans_count = self.send_buffer[self.base]
                                self.send_segment_raw(segment)
                                self.send_buffer[self.base] = (segment, time.time(), retrans_count + 1)
                                with self.stats_lock:
                                    self.stats['fast_retransmissions'] += 1
                    else:
                        self.ack_count[ack_num] = 1
                    
                    if ack_num != self.base: #Sliding window protocol - update the base
                        diff = (ack_num - self.base) & 0xFFFF
                        if 0 < diff <= self.max_win + MSS: # check if data for the ack exists
                            self.base = ack_num # cummulative ack mechanism 
                            
                            for seq in list(self.send_buffer.keys()): # cummulative ack mechanism - delete unneeded segments frim buffers
                                if ((seq - self.base) & 0xFFFF) > 32768:
                                    del self.send_buffer[seq]
                            
                            for old_ack in list(self.ack_count.keys()): # delete old ack counters
                                if ((old_ack - ack_num) & 0xFFFF) > 32768:
                                    del self.ack_count[old_ack] 
            except Empty:
                continue
            except Exception as e:
                print(f"ACK processing thread error: {e}")
                break
    
    def handshake(self):
        self.start_time = time.time()
        syn = URPSegment(self.isn, FLAG_SYN)
        
        with self.stats_lock:
            self.stats['original_segments_sent'] += 1
        
        for attempt in range(100): #Max handshakes tries 100
            self.send_segment_raw(syn)
            
            start = time.time()
            while time.time() - start < self.rto: # * 3:
                try:
                    ack = self.ack_queue.get(timeout=0.01)
                    if ack and ack.flags == FLAG_ACK and ack.seq_num == (self.isn + 1) & 0xFFFF:
                        return True
                except Empty:
                    continue
            
            if attempt < 99:               ############### Check
                with self.stats_lock:
                    self.stats['timeout_retransmissions'] += 1
        
        return False
    
    def send_file(self):
        with open(self.filename, 'rb') as f:
            data = f.read()
        
        if not data:
            return True
        
        segments = []
        seq = self.base
        for i in range(0, len(data), MSS):           #Dnamically chuinking the entire file
            chunk = data[i:i+MSS]
            segments.append(URPSegment(seq, 0, chunk))
            seq = (seq + len(chunk)) & 0xFFFF
        
        with self.stats_lock:
            self.stats['original_data_sent'] = len(data)
            self.stats['original_segments_sent'] += len(segments)
        
        total_bytes = len(data)
        expected_final = (self.base + total_bytes) & 0xFFFF
        seg_idx = 0
        last_progress = time.time()
        
        while True:
            now = time.time()
            
            with self.lock:
                while seg_idx < len(segments):
                    seg = segments[seg_idx]
                    bytes_in_flight = (self.next_seq - self.base) & 0xFFFF
                    
                    if bytes_in_flight >= self.max_win: # maximum buffer check
                        break
                    
                    if seg.seq_num not in self.send_buffer:
                        self.send_queue.put(seg)
                        self.next_seq = (seg.seq_num + len(seg.data)) & 0xFFFF
                        seg_idx += 1
                    else:
                        break
                
                if self.base == expected_final:
                    break
        
        return True
    
    def close_connection(self):
        with self.lock:
            fin_seq = self.base
        
        fin = URPSegment(fin_seq, FLAG_FIN)
        
        with self.stats_lock:
            self.stats['original_segments_sent'] += 1
        
        for attempt in range(5): #5 trials to send
            self.send_segment_raw(fin)
            
            start = time.time()
            while time.time() - start < self.rto: # * 3: #Wait up to 3 × RTO for an ACK.
                try:
                    ack = self.ack_queue.get(timeout=0.01) #poll queue
                    if ack and ack.flags == FLAG_ACK and ack.seq_num == (fin_seq + 1) & 0xFFFF:
                        return True
                except Empty:
                    continue
            
            if attempt < 4:
                with self.stats_lock:
                    self.stats['timeout_retransmissions'] += 1
        
        return True
    
    def write_statistics(self):
        with self.log_lock:
            self.log_file.write(f"\nOriginal data sent: {self.stats['original_data_sent']}\n")
            self.log_file.write(f"Total data sent: {self.stats['total_data_sent']}\n")
            self.log_file.write(f"Original segments sent: {self.stats['original_segments_sent']}\n")
            self.log_file.write(f"Total segments sent: {self.stats['total_segments_sent']}\n")
            self.log_file.write(f"Timeout retransmissions: {self.stats['timeout_retransmissions']}\n")
            self.log_file.write(f"Fast retransmissions: {self.stats['fast_retransmissions']}\n")
            self.log_file.write(f"Duplicate acks received: {self.stats['duplicate_acks_received']}\n")
            self.log_file.write(f"Corrupted acks discarded: {self.stats['corrupted_acks_discarded']}\n")
            self.log_file.write(f"PLC forward segments dropped: {self.stats['plc_forward_dropped']}\n")
            self.log_file.write(f"PLC forward segments corrupted: {self.stats['plc_forward_corrupted']}\n")
            self.log_file.write(f"PLC reverse segments dropped: {self.stats['plc_reverse_dropped']}\n")
            self.log_file.write(f"PLC reverse segments corrupted: {self.stats['plc_reverse_corrupted']}\n")
    
    def run(self): #Main thread
        self.running = True
        
        send_thread = threading.Thread(target=self.send_thread_func, daemon=True)
        receive_thread = threading.Thread(target=self.receive_thread_func, daemon=True)
        timer_thread = threading.Thread(target=self.timer_thread_func, daemon=True)
        ack_process_thread = threading.Thread(target=self.process_ack_thread_func, daemon=True)
        
        send_thread.start()
        receive_thread.start()
        timer_thread.start()
        ack_process_thread.start()
        
        if not self.handshake():
            print("Handshake failed - unexpected receiver behavior")
            self.running = False
            self.log_file.close()
            return
        
        self.send_file()
        self.close_connection()
        
        self.running = False
        self.send_queue.put(None)
        self.ack_queue.put(None)
        
        send_thread.join(timeout=1)
        receive_thread.join(timeout=1)
        timer_thread.join(timeout=1)
        ack_process_thread.join(timeout=1)
        
        self.write_statistics()
        self.log_file.close()
        self.sock.close()

def main():
    if len(sys.argv) != 10: #input check
        print("Expected Input format is: python3 sender.py sender_port receiver_port file max_win rto flp rlp fcp rcp")
        sys.exit(1)
    
    sender = Sender(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]), float(sys.argv[6]), float(sys.argv[7]), float(sys.argv[8]), float(sys.argv[9]))
    sender.run()

if __name__ == '__main__':
    main()