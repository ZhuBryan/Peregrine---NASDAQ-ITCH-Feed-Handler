// Stage 6: receiving the feed over UDP. Tracker decisions 32-34.
//
// The protocol (NASDAQ MoldUDP64), as tools/moldsend.cpp speaks it:
//   data packet          session (10 bytes), sequence number of its first message (8, big-endian),
//                        message count (2), then that many messages, each a 2-byte length and
//                        the message
//   heartbeat            message count 0
//   end of session       message count 0xFFFF; its sequence number is one past the last message
//   retransmit request   session (10), first sequence number wanted (8), how many (2), sent
//                        back to the address the data came from; moldsend answers on that socket
//
// Sequence numbers count messages, starting at 1. UDP may drop or reorder packets.
//
// The contract is end to end: tests/stage6_udp.sh runs `itchfh --udp <ip> <port>` while
// moldsend drops every 50th packet, and requires the same output as a file replay. Everything
// in this file is yours to design.
#pragma once
