import json


# py_obj -> json_str -> msg_encoded
def encode_msg_from_dict( msg: dict ) -> bytes:
    return json.dumps( msg ).encode()



# msg_encoded -> json_str -> py_obj
def decode_msg_to_dict( msg: bytes ) -> dict:
    return json.loads( msg.decode() )
