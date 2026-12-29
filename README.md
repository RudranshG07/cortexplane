# cortex plane

distributed inference control plane for ai agents.

built so an agent keeps going when a computer dies. sends every step to the machine that can finish it first and copies the kv cache to the others, so if you kill one in the middle of an answer, another finishes it.
