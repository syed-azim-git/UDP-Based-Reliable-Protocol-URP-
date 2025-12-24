#Code by Syed Azim (z5699071)

import sys
import socket
import struct
import time
import threading

MSS = 1000
HEADER_SIZE = 6 # 2 bytes seq + 2 bytes reserved/flags + 2 bytes CRC
ISN_MAX = 65535
MSL = 1.0
TIME_WAIT_DURATION = 2 * MSL

FLAG_ACK = 0b001
FLAG_SYN = 0b010
FLAG_FIN = 0b100

STATE_CLOSED = 0
STATE_LISTEN = 1
STATE_ESTABLISHED = 2
STATE_TIME_WAIT = 3

def calculate_crc16(data): #Error detection - CRC # CRC calculation function # This CRC function code was inspired from "https://www.askpython.com/python/examples/crc-16-bit-manual-calculation"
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
    def __init__(self, seq_num, flags, data=b''):
        self.seq_num = seq_num & 0xFFFF
        self.flags = flags
        self.data = data
        self.crc = 0
    
    def pack(self): #Pack: seq(2) + reserved/flags(2) + crc(2) + data """
        reserved_flags = self.flags & 0x07
        header_no_crc = struct.pack('!HH', self.seq_num, reserved_flags)
        crc_input = header_no_crc + self.data
        self.crc = calculate_crc16(crc_input) #CRC
        header = struct.pack('!HHH', self.seq_num, reserved_flags, self.crc) # Packet
        return header + self.data
    
    @staticmethod
    def unpack(data):
        if len(data) < HEADER_SIZE:
            return None
        seq_num, reserved_flags, received_crc = struct.unpack('!HHH', data[:6]) # Extract header
        flags = reserved_flags & 0x07
        payload = data[6:]
        header_no_crc = struct.pack('!HH', seq_num, reserved_flags) # Verify CRC (header without crc)
        crc_input = header_no_crc + payload
        calculated_crc = calculate_crc16(crc_input)
        if calculated_crc != received_crc: # Verify CRC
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

class Receiver:
    def __init__(self, receiver_port, sender_port, filename, max_win):
        self.receiver_port = receiver_port
        self.sender_port = sender_port
        self.filename = filename
        self.max_win = max_win
        
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('127.0.0.1', receiver_port))
        self.sock.settimeout(1.0)
        
        self.state_lock = threading.Lock()
        self.state = STATE_LISTEN # State
        self.expected_seq = 0
        self.syn_seq = None
        self.fin_seq = None
        self.buffer = {}
        self.file_data = bytearray()
        self.data_lock = threading.Lock()
        
        self.start_time = None

        self.stats = {
            'original_data_received': 0,
            'total_data_received': 0,
            'original_segments_received': 0,
            'total_segments_received': 0,
            'corrupted_segments_discarded': 0,
            'duplicate_segments_received': 0,
            'total_acks_sent': 0,
            'duplicate_acks_sent': 0
        }
        self.stats_lock = threading.Lock()
        
        self.received_seqs = set() # Tracking
        self.last_ack = None
        
        self.timer_expired = threading.Event() # Timer thread control
        self.timer_thread = None
        
        self.log_file = open('Receiver_log.txt', 'w')
        self.log_lock = threading.Lock()
    
    def get_time_ms(self):
        if self.start_time is None:
            return 0.0
        return (time.time() - self.start_time) * 1000.0
    
    def log(self, direction, status, seg_type, seq, size):
        timestamp = self.get_time_ms()
        log_line = f"{direction} {status} {timestamp:.2f} {seg_type} {seq} {size}\n"
        with self.log_lock:
            self.log_file.write(log_line)
            self.log_file.flush()
    
    def send_ack(self, ack_num):
        ack = URPSegment(ack_num, FLAG_ACK)
        self.sock.sendto(ack.pack(), ('127.0.0.1', self.sender_port))
        self.log("snd", "ok", "ACK", ack_num, 0)
        
        with self.stats_lock:
            self.stats['total_acks_sent'] += 1
            if self.last_ack == ack_num:
                self.stats['duplicate_acks_sent'] += 1
            self.last_ack = ack_num
    
    def time_wait_timer_thread(self): # Timer thread
        time.sleep(TIME_WAIT_DURATION)
        self.timer_expired.set()
    
    def handle_syn(self, seg): #SYN Handling
        with self.state_lock: #Ack when reveived during listening
            if self.state == STATE_LISTEN:
                self.log("rcv", "ok", "SYN", seg.seq_num, 0)
                with self.stats_lock:
                    self.stats['original_segments_received'] += 1
                    self.stats['total_segments_received'] += 1
                
                self.syn_seq = seg.seq_num
                self.expected_seq = (seg.seq_num + 1) & 0xFFFF
                self.send_ack(self.expected_seq)
                self.state = STATE_ESTABLISHED
                return True
            elif self.state == STATE_ESTABLISHED: # Increament duplicate ACK during established state
                if seg.seq_num == self.syn_seq:
                    self.log("rcv", "ok", "SYN", seg.seq_num, 0)  
                    with self.stats_lock:
                        self.stats['total_segments_received'] += 1
                        self.stats['duplicate_segments_received'] += 1
                    
                    self.send_ack(self.expected_seq)
                    return True
                else: # Unexpected sequence number - print to terminal
                    print("Connection reset: Unexpected SYN with different seq")
                    self.state = STATE_CLOSED
                    return False
        return False
    
    def handle_data(self, seg):
        with self.state_lock:
            if self.state != STATE_ESTABLISHED: #Unexpected
                print("Connection reset: DATA received in wrong state")
                self.state = STATE_CLOSED
                return False
        
        self.log("rcv", "ok", "DATA", seg.seq_num, len(seg.data))
        with self.stats_lock:
            self.stats['total_segments_received'] += 1
            self.stats['total_data_received'] += len(seg.data)
        
        with self.data_lock:
            if seg.seq_num in self.received_seqs: #Duplicate receive
                with self.stats_lock:
                    self.stats['duplicate_segments_received'] += 1
                self.send_ack(self.expected_seq)
                return True
            
            if seg.seq_num == self.expected_seq: # Expected data - correct receive
                self.received_seqs.add(seg.seq_num)
                self.file_data.extend(seg.data)
                
                with self.stats_lock:
                    self.stats['original_data_received'] += len(seg.data)
                    self.stats['original_segments_received'] += 1
                
                self.expected_seq = (self.expected_seq + len(seg.data)) & 0xFFFF
                
                while self.expected_seq in self.buffer: #Check for next data packet in buffer
                    buffered = self.buffer.pop(self.expected_seq) #If found pop and add
                    self.received_seqs.add(self.expected_seq)
                    self.file_data.extend(buffered)
                    
                    with self.stats_lock:
                        self.stats['original_data_received'] += len(buffered)
                        self.stats['original_segments_received'] += 1
                    
                    self.expected_seq = (self.expected_seq + len(buffered)) & 0xFFFF
                
                self.send_ack(self.expected_seq)
            
            elif self.seq_greater_than(seg.seq_num, self.expected_seq): #If future packet received add to buffer
                if seg.seq_num not in self.buffer:
                    self.buffer[seg.seq_num] = seg.data
                self.send_ack(self.expected_seq)
            
            else:
                with self.stats_lock:
                    self.stats['duplicate_segments_received'] += 1
                self.send_ack(self.expected_seq)
        
        return True
    
    def handle_fin(self, seg):
        with self.state_lock:
            if self.state != STATE_ESTABLISHED:
                print("Connection reset: FIN received in wrong state")
                self.state = STATE_CLOSED
                return False
        
        self.log("rcv", "ok", "FIN", seg.seq_num, 0)
        with self.stats_lock:
            self.stats['original_segments_received'] += 1
            self.stats['total_segments_received'] += 1
        
        self.fin_seq = seg.seq_num
        self.send_ack((seg.seq_num + 1) & 0xFFFF)
        
        with self.state_lock:
            self.state = STATE_TIME_WAIT
        
        self.timer_expired.clear()
        self.timer_thread = threading.Thread(target=self.time_wait_timer_thread, daemon=True)
        self.timer_thread.start()
        
        return True
    
    def handle_time_wait_segment(self, seg):
        if seg and seg.flags == FLAG_FIN and seg.seq_num == self.fin_seq:
            self.log("rcv", "ok", "FIN", seg.seq_num, 0)
            
            with self.stats_lock:
                self.stats['total_segments_received'] += 1
                self.stats['duplicate_segments_received'] += 1
            
            self.send_ack((seg.seq_num + 1) & 0xFFFF)
            return True
        return False
    
    def seq_greater_than(self, a, b):
        diff = (a - b) & 0xFFFF
        return 0 < diff < 32768
    
    def run(self):
        self.state = STATE_LISTEN
        self.start_time = time.time()
        
        while True:
            with self.state_lock:
                current_state = self.state
            
            if current_state == STATE_CLOSED: #Closed connection
                break
            
            if current_state == STATE_TIME_WAIT: #Time wait state
                if self.timer_expired.is_set():
                    with self.state_lock:
                        self.state = STATE_CLOSED #timer expires and hence close connection
                    break
            
            try:
                if current_state == STATE_TIME_WAIT:
                    self.sock.settimeout(0.5) #Shorter timeout in TIME_WAIT to more quickly detect expirati
                else:
                    self.sock.settimeout(1.0)
                
                data, _ = self.sock.recvfrom(4096) #receive data
                seg = URPSegment.unpack(data)
                
                if not seg: # corrupted packet
                    with self.stats_lock:
                        self.stats['corrupted_segments_discarded'] += 1
                    
                    try:
                        seq_num = struct.unpack('!H', data[:2])[0]
                        flags = struct.unpack('!H', data[2:4])[0] & 0x07
                        
                        if flags == FLAG_SYN:
                            seg_type = "SYN"
                        elif flags == FLAG_FIN:
                            seg_type = "FIN"
                        elif flags == FLAG_ACK:
                            seg_type = "ACK"
                        else:
                            seg_type = "DATA"
                        
                        self.log("rcv", "cor", seg_type, seq_num, 0)
                    except:
                        pass
                    continue
                
                if current_state == STATE_TIME_WAIT:
                    self.handle_time_wait_segment(seg)
                    continue
                if seg.flags == FLAG_SYN:
                    if not self.handle_syn(seg):
                        break
                elif seg.flags == 0:  # DATA
                    if not self.handle_data(seg):
                        break
                elif seg.flags == FLAG_FIN:
                    if not self.handle_fin(seg):
                        break
                elif seg.flags == FLAG_ACK:
                    print("Connection reset: Unexpected ACK segment")
                    with self.state_lock:
                        self.state = STATE_CLOSED
                    break
            
            except socket.timeout:
                if current_state == STATE_LISTEN:
                    continue
                elif current_state == STATE_TIME_WAIT:
                    continue
                else:
                    print("Connection timeout: Wait to continue receive, or else exit")
                    #break
                    continue
            
            except Exception as e:
                print(f"Receiver error: {e}")
                break
        
        if self.timer_thread and self.timer_thread.is_alive(): #If TIME_WAIT timer thread exists, wait for it
            self.timer_thread.join(timeout=TIME_WAIT_DURATION + 1)
        
        with self.data_lock:
            if self.file_data:
                with open(self.filename, 'wb') as f:
                    f.write(self.file_data)
        
        self.write_statistics()
        self.log_file.close()
        self.sock.close()
    
    def write_statistics(self):
        with self.log_lock:
            self.log_file.write(f"\nOriginal data received: {self.stats['original_data_received']}\n")
            self.log_file.write(f"Total data received: {self.stats['total_data_received']}\n")
            self.log_file.write(f"Original segments received: {self.stats['original_segments_received']}\n")
            self.log_file.write(f"Total segments received: {self.stats['total_segments_received']}\n")
            self.log_file.write(f"Corrupted segments discarded: {self.stats['corrupted_segments_discarded']}\n")
            self.log_file.write(f"Duplicate segments received: {self.stats['duplicate_segments_received']}\n")
            self.log_file.write(f"Total acks sent: {self.stats['total_acks_sent']}\n")
            self.log_file.write(f"Duplicate acks sent: {self.stats['duplicate_acks_sent']}\n")

def main():
    if len(sys.argv) != 5: #Input argument check
        print("Expected input format is: python3 receiver.py receiver_port sender_port file max_win")
        sys.exit(1)
    
    receiver = Receiver(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
    receiver.run()

if __name__ == '__main__':
    main()