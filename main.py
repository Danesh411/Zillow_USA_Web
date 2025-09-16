import datetime
import os
import json
import pymongo
import time
import hashlib
# import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from scrapy import Selector
from curl_cffi import requests
MAX_THREADS = 1

#TODO:: Mongo Connection string
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "Zillow_US_feasiblity"
COLLECTION_INPUT = "sitemaps_inputs"
COLLECTION_OUTPUT = "sitemaps_outputs"

#TODO:: Pagesave conection path
try:
    PAGESAVE_PATH = Path("D:/Sharma Danesh/Pagesave/Zillow_US_feasiblity/product_page_data/10_07_2025")
    PAGESAVE_PATH.mkdir(parents=True, exist_ok=True)
except Exception as e:
    print(e)

#TODO:: Url headers
headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'en-US,en;q=0.9',
    'cache-control': 'max-age=0',
    'if-none-match': 'W/"d96ad-z079gU00JdLZuDR5sZL493gMvX8"',
    'priority': 'u=0, i',
    'sec-ch-ua': '"Google Chrome";v="137", "Chromium";v="137", "Not/A)Brand";v="24"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'same-origin',
    'sec-fetch-user': '?1',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36',
    # 'cookie': 'zguid=24|%243d232d2a-ae02-4d0b-86b0-1aba9cbcfaee; _ga=GA1.2.556846192.1748870984; _gid=GA1.2.603252170.1748870984; zjs_anonymous_id=%223d232d2a-ae02-4d0b-86b0-1aba9cbcfaee%22; zjs_user_id=null; zg_anonymous_id=%2219d18887-1abc-42ae-8217-577d00235fe0%22; zjs_user_id_type=%22encoded_zuid%22; _pxvid=a56786c6-3fb5-11f0-9c8a-7e1d84c7dbd3; _gcl_au=1.1.65703312.1748870985; _pin_unauth=dWlkPU1UZGlZVE5qTXpBdE9ESm1ZUzAwTmpjeUxUZzJOell0TmpkaE5tVXdOR1E1WldZMg; _fbp=fb.1.1748870986184.120482922166408019; _tt_enable_cookie=1; _ttp=01JWRDAYFF8FAA4V5GQTP9YPY7_.tt.1; _scid=hOanT0jdxkE4NuCsoRZVKJX7Y86F4IPZ; _ScCbts=%5B%5D; _sctr=1%7C1748802600000; zgsession=1|acdb1158-37ee-40c6-918e-b83eea0bd052; pxcts=9f7d47ff-403d-11f0-9e01-beb9a4053487; JSESSIONID=C24DBAA971AA0831236C58DD721CA6EC; AWSALB=HKQGK8RFEwuat83Fy1ubUWr5qIEDBjjqNXDiCdUniUlJ0W8Bs8xpnUbVs1gM05dsv33h3Dd6ntkYdnpPQF/MkLdI7x+q/4nFql+Pt0vK1IzmQ/Pc7Bc7dMDO2/uy; AWSALBCORS=HKQGK8RFEwuat83Fy1ubUWr5qIEDBjjqNXDiCdUniUlJ0W8Bs8xpnUbVs1gM05dsv33h3Dd6ntkYdnpPQF/MkLdI7x+q/4nFql+Pt0vK1IzmQ/Pc7Bc7dMDO2/uy; __gads=ID=89103b462c77c9b3:T=1748871080:RT=1748929389:S=ALNI_MaePQgTCLNcUIsRQzQuRV8O2gSDCg; __gpi=UID=0000111c29c6a3a5:T=1748871080:RT=1748929389:S=ALNI_MYjGRM6MoJU4uvRRGxcMkR3yx072Q; __eoi=ID=119b7b2a2e72f41d:T=1748871080:RT=1748929389:S=AA-AfjZ4APKkyhl0DzvLTW5N1l5V; search=6|1751521393514%7Crect%3D29.957209229176986%2C-81.23625947021485%2C29.823264738204326%2C-81.41822052978516%26rid%3D26900%26disp%3Dmap%26mdm%3Dauto%26p%3D1%26listPriceActive%3D1%26fs%3D1%26fr%3D0%26mmm%3D0%26rs%3D0%26singlestory%3D0%26housing-connector%3D0%26parking-spots%3Dnull-%26abo%3D0%26garage%3D0%26pool%3D0%26ac%3D0%26waterfront%3D0%26finished%3D0%26unfinished%3D0%26cityview%3D0%26mountainview%3D0%26parkview%3D0%26waterview%3D0%26hoadata%3D1%26zillow-owned%3D0%263dhome%3D0%26showcase%3D0%26featuredMultiFamilyBuilding%3D0%26onlyRentalStudentHousingType%3D0%26onlyRentalIncomeRestrictedHousingType%3D0%26onlyRentalMilitaryHousingType%3D0%26onlyRentalDisabledHousingType%3D0%26onlyRentalSeniorHousingType%3D0%26commuteMode%3Ddriving%26commuteTimeOfDay%3Dnow%09%0926900%09%7B%22isList%22%3Atrue%2C%22isMap%22%3Atrue%7D%09%09%09%09%09; _rdt_uuid=1748870985570.97517302-6e2d-424f-868c-e473c8f86216; _scid_r=k2anT0jdxkE4NuCsoRZVKJX7Y86F4IPZbA5ibQ; _uetsid=a65c03903fb511f081ec9ba8c290dd35; _uetvid=a65c32c03fb511f0b1e2a777be1d5b8f; ttcsid=1748929393682::zCbIv9HxoW5lTbu9W0z-.2.1748929393683; DoubleClickSession=true; tfpsi=3e146ae9-ab2a-4ee6-90d6-7be5684d854f; _clck=1eiky92%7C2%7Cfwg%7C0%7C1979; ttcsid_CN5P33RC77UF9CBTPH9G=1748929393681::h0oW4g7-WRN1ZXEg45rT.2.1748929395979; _clsk=pamzln%7C1748929783556%7C2%7C0%7Cl.clarity.ms%2Fcollect; _px3=d04c78d7429a2c382ec7bbee2180b82fbe5ccef9963da7643564fc4bc3cde111:GIe6oMGLTaFYlsww9ZHPPXieLr/LlN2j5unoSfoDetGPjWWvYSC1IaCVn6iMK7rpl6pxkBUlLDxmgc1Y35Csyg==:1000:7izifwUrmAWNtDyqkkZBBtboQJ+6y1OqjZZE87CknjNnxDH5iQ9zLtqX6E4bw20Vz5wsA36rmt38lJgqwbvToOBDuUxnsWk1dKU+WJZzz3bnXh2lJco8cFAvGib2Rna6HNpVKP4GU3VjyqHt2gOqkxDUHkw5CG3EpjQtnx5BzN35WefSxz5IE9Xww6zzUbQkk8g1pJGluhily8GM4V6DItX85s6DKayKCu5rCzx2GuM=',
}

def pagesave_portion(join_path, fetch_Product_URL):
    try:
        attempts = 0
        max_attempts = 3
        my_selector = ''

        while attempts < max_attempts and not my_selector:
            try:
                response = requests.get(url=fetch_Product_URL, headers=headers, impersonate="chrome120")
                if response.status_code == 200 and ("__NEXT_DATA__" in response.text and "gdpClientCache" in response.text):
                    try:
                        with open(join_path, "w", encoding="utf-8") as file:
                            file.write(response.text)
                        my_selector = response.text
                    except Exception as e:
                        print(f"File write error: {e}")
            except Exception as e:
                print(f"Request error: {e}")
            attempts += 1
            if not my_selector:
                time.sleep(2)
        return my_selector
    except Exception as e:
        return ""

def process_task(fetch_Product_URL):
    fetch_Product_ID = (fetch_Product_URL.replace("_zpid/","")).split("/")[-1]
    page_name = f"{fetch_Product_ID}.html"
    join_path = PAGESAVE_PATH / page_name

    if os.path.exists(join_path):my_selector = open(join_path, "r", encoding="utf-8").read()
    else:my_selector = pagesave_portion(join_path, fetch_Product_URL)

    if my_selector:
        try:
            if "__NEXT_DATA__" in my_selector:
                my_common_selector = Selector(text=my_selector)
                contains_json = my_common_selector.xpath('//script[contains(@id,"__NEXT_DATA__")]//text()').get()
                json_contain = json.loads(contains_json)
                final_data_json = json_contain.get("props").get("pageProps").get("componentProps").get("gdpClientCache")
                final_data_json_dict = json.loads(final_data_json)
        except Exception as e:
            print(e)

        item = {}

        #TODO::Product Url // Product ID
        item['Product Url'] = fetch_Product_URL
        item['Product ID'] = fetch_Product_ID

        if "NotForSaleShopperPlatformFullRenderQuery" not in contains_json and "ForSalePriorityQuery" in contains_json:
            data_dict_key = (
                'ForSalePriorityQuery{{'
                '"zpid":{zpid},"platform":"DESKTOP_WEB","formType":"OPAQUE",'
                '"contactFormRenderParameter":{{"zpid":{zpid},"platform":"desktop","isDoubleScroll":true}},'
                '"skipCFRD":false'
                '}}'
            ).format(zpid=fetch_Product_ID)
        elif "ForSalePriorityQuery" not in contains_json and "NotForSaleShopperPlatformFullRenderQuery" not in contains_json:
            data_dict_key = (
                'ForSaleShopperPlatformFullRenderQuery{{'
                '"zpid":{zpid},"platform":"DESKTOP_WEB","formType":"OPAQUE",'
                '"contactFormRenderParameter":{{"zpid":{zpid},"platform":"desktop","isDoubleScroll":true}},'
                '"skipCFRD":false'
                '}}'
            ).format(zpid=fetch_Product_ID)
        else:
            data_dict_key = (
                'NotForSaleShopperPlatformFullRenderQuery{{"zpid":{zpid},"altId":null,"deviceType":"desktop"}}'
            ).format(zpid=fetch_Product_ID)

        sub_loop = final_data_json_dict.get(data_dict_key)


        #TODO::Property Address
        try:
            Property_Street_Address = sub_loop.get('property').get("streetAddress")
            Property_Street_city = sub_loop.get('property').get("city")
            Property_Street_state = sub_loop.get('property').get("state")
            Property_Street_zipcode = sub_loop.get('property').get("zipcode")
            Property_Address = f"{Property_Street_Address}, {Property_Street_city}, {Property_Street_state} {Property_Street_zipcode}" if (Property_Street_Address and Property_Street_city and Property_Street_state and Property_Street_zipcode) else ""
            item['Property Address'] = Property_Address
        except:
            ...

        #TODO::Coordinates
        try:
            Property_latitude = json_contain.get('props').get("pageProps").get("componentProps").get("searchPageStateParams").get("query").get("latitude")
            Property_longitude = json_contain.get('props').get("pageProps").get("componentProps").get("searchPageStateParams").get("query").get("longitude")
            Coordinates_item = {}
            Coordinates_item['Latitude'] = Property_latitude
            Coordinates_item['Longitude'] = Property_longitude
            item['Coordinates'] = Coordinates_item
        except:...

        #TODO::Beds Count
        try:
            Beds_Count_check = sub_loop.get("property").get('resoFacts').get('bedrooms')
            Beds_Count = Beds_Count_check if Beds_Count_check else ""
            item['Beds Count'] = Beds_Count
        except:...

        #TODO::Baths Count
        try:
            Baths_Count_check = sub_loop.get("property").get('resoFacts').get('bathrooms')
            Baths_Count = Baths_Count_check if Baths_Count_check else ""
            item['Baths Count'] = Baths_Count
        except:...

        #TODO::Features........

        #TODO::Interior Features
        try:
            Features_dict = {}
            Interior_Bathroom_check = sub_loop.get("property").get('resoFacts').get('bathrooms')
            Features_dict['Interior Bathrooms'] = Interior_Bathroom_check if Interior_Bathroom_check else ""
            Interior_Bedrooms = sub_loop.get("property").get('resoFacts').get('bedrooms')
            Features_dict['Interior Bedrooms'] = Interior_Bedrooms if Interior_Bedrooms else ""
            Interior_Cooling  = sub_loop.get("property").get('resoFacts').get('cooling')
            Features_dict['Interior Cooling'] = Interior_Cooling if Interior_Cooling else ""
            Interior_Appliances = sub_loop.get("property").get('resoFacts').get('appliances')
            Features_dict['Interior Appliances'] = Interior_Appliances if Interior_Appliances else ""
            Interior_area = sub_loop.get("property").get('resoFacts').get('livingArea')
            Features_dict['Interior area'] = Interior_area if Interior_area else ""
            Interior_Heating = sub_loop.get("property").get('resoFacts').get('heating')
            Features_dict['Interior Heating'] = Interior_Heating if Interior_Heating else ""
            Interior_Flooringtype = sub_loop.get("property").get('resoFacts').get('constructionMaterials')
            Features_dict['Interior Flooringtype'] = Interior_Flooringtype if Interior_Flooringtype else ""
            item['Interior Features'] = Features_dict if Features_dict else ""
        except:...

        #TODO::Exterior Features
        try:
            Features_dict = {}
            Exterior_Lot_size_check = sub_loop.get("property").get('resoFacts').get('lotSize')
            Features_dict['Exterior Lotsize'] = Exterior_Lot_size_check if Exterior_Lot_size_check else ""
            Exterior_Garage_type_and_capacity = sub_loop.get("property").get('resoFacts').get('parkingFeatures')
            Features_dict['Exterior Garagetype & capacity'] = Exterior_Garage_type_and_capacity if Exterior_Garage_type_and_capacity else ""
            Exterior_Pool = sub_loop.get("property").get('resoFacts').get('poolFeatures')
            Features_dict['Exterior Pool'] = Exterior_Pool if Exterior_Pool else ""
            Exterior_patioAndPorchFeatures = sub_loop.get("property").get('resoFacts').get('patioAndPorchFeatures')
            Features_dict['Exterior Patio & deck'] = Exterior_patioAndPorchFeatures if Exterior_patioAndPorchFeatures else ""
            Exterior_Landscaping = sub_loop.get("property").get('resoFacts').get('view')
            Features_dict['Exterior Landscaping'] = Exterior_Landscaping if Exterior_Landscaping else ""
            item['Exterior Features'] = Features_dict if Features_dict else ""
        except:...


        #TODO:: Visual Data........

        #TODO:: Property IMGs
        try:
            Product_IMGs_list = []
            Product_img_list_check = sub_loop.get("property").get("responsivePhotos")
            for img_looping in Product_img_list_check:
                Product_IMGs_take = img_looping.get("url")
                Product_IMGs_list.append(Product_IMGs_take)
            item["Property IMGs"] = Product_IMGs_list if Product_IMGs_list else ""
        except:...

        #TODO:: Property 3D view IMG
        try:
            Property_3D_view_IMG_check = sub_loop.get("property").get("streetViewTileImageUrlMediumAddress")
            Property_3D_IMGs = Property_3D_view_IMG_check
            item["Property 3D view IMGs"] = ""
        except:...

        #TODO:: Property History
        try:
            Property_History_dict = {}
            Property_History_zestimate_check = sub_loop.get('property').get("adTargets").get("zestimate")
            Property_History_dict['Property Zestimate'] = Property_History_zestimate_check if Property_History_zestimate_check else ""
            Property_History_Estimated_sales_range_check = sub_loop.get('property').get("adTargets").get("zestibuck")
            Property_History_dict['Property Estimated Sales Range'] = Property_History_Estimated_sales_range_check if Property_History_Estimated_sales_range_check else ""
            Property_History_Rent_Zestimate_check = sub_loop.get('property').get("rentZestimate")
            Property_History_dict['Property Rent Zestimate'] = Property_History_Rent_Zestimate_check if Property_History_Rent_Zestimate_check else ""
            item['Property History'] = Property_History_dict if Property_History_dict else ""
        except:...

        #TODO:: Neighborhood Information........
        try:
            Neighborhood_information =sub_loop.get("property").get("parentRegion").get("name")
            item['Neighborhood'] = Neighborhood_information.strip() if Neighborhood_information else ""
        except:...

        #TODO:: Nearby Schools
        try:
            Nearby_Schools_list = []
            Nearby_Schools_check = sub_loop.get("property").get("schools")
            for Nearby_Schools_looping in Nearby_Schools_check:
                Nearby_Schools_dict = {}
                School_name = Nearby_Schools_looping.get("name")
                School_type = Nearby_Schools_looping.get("type")
                School_rating = Nearby_Schools_looping.get("rating")
                Nearby_Schools_dict['School name'] = School_name if School_name else ""
                Nearby_Schools_dict['School type'] = School_type if School_type else ""
                Nearby_Schools_dict['School rating'] = School_rating if School_rating else ""
                Nearby_Schools_list.append(Nearby_Schools_dict)
            item['Nearby Schools'] = Nearby_Schools_list if Nearby_Schools_list else ""
        except:...

        #TODO:: Nearby Places
        try:
            item['Nearby Places'] = ''
        except:...


        #TODO:: Sales & Tax History........

        #TODO:: Property Sales History
        try:
            Property_Sales_History_list = []
            Property_Sales_History_check = sub_loop.get("property").get("priceHistory")
            for Sales_History_looping in Property_Sales_History_check:
                Property_Sales_History_dict = {}
                Property_Sales_History_Price = Sales_History_looping.get("price")
                Property_Sales_History_date = Sales_History_looping.get("date")
                Property_Sales_History_dict['Price'] = Property_Sales_History_Price if Property_Sales_History_Price else ""
                Property_Sales_History_dict['date'] = Property_Sales_History_date if Property_Sales_History_date else ""
                Property_Sales_History_list.append(Property_Sales_History_dict)
            item["Property Sales History"] = Property_Sales_History_list if Property_Sales_History_list else ""
        except:...

        #TODO:: Property Tax History
        try:
            Property_Tax_History_list = []
            Property_Tax_History_check = sub_loop.get("property").get("taxHistory")
            for Tax_History_looping in Property_Tax_History_check:
                Property_Tax_History_dict = {}
                Property_Tax_History_Year_check = Tax_History_looping.get("time")
                timestamp_ms = Property_Tax_History_Year_check
                timestamp_s = timestamp_ms / 1000
                dt = datetime.datetime.fromtimestamp(timestamp_s)
                Property_Tax_History_Year = dt.year
                Property_Tax_History_Tax = Tax_History_looping.get("taxPaid")
                Property_Tax_History_assessment = Tax_History_looping.get("value")

                Property_Tax_History_dict['Year'] = Property_Tax_History_Year if Property_Tax_History_Year else ""
                Property_Tax_History_dict['Property taxes'] = Property_Tax_History_Tax if Property_Tax_History_Tax else ""
                Property_Tax_History_dict['Tax assessment'] = Property_Tax_History_assessment if Property_Tax_History_assessment else ""
                Property_Tax_History_list.append(Property_Tax_History_dict)
            item["Property Tax History"] = Property_Tax_History_list if Property_Tax_History_list else ""
        except:...

        #TODO:: Seller Information........
        try:
            item['Seller Name'] = ""
            item['Seller Contact Information'] = ""
        except:...

        #TODO::HOA.........
        try:
            HOA_check = json_contain.get("property").get("monthlyHoaFee")
            item["HOA"] = "Yes" if HOA_check else "No"
        except:...

        #TODO:: Seller Agent Information........
        try:
            Seller_Agent_Name_check = sub_loop.get("property").get("listedBy")[0].get("elements")[0].get('text')
            Seller_Agent_Name_contact = sub_loop.get("property").get("listedBy")[0].get("elements")[1].get('text')
            item['Agent Name'] = Seller_Agent_Name_check if Seller_Agent_Name_contact else ""
            item['Agent Contact Information'] = Seller_Agent_Name_contact if Seller_Agent_Name_contact else ""
            item['Agent Brokerage'] = ""
        except:...

        #TODO:: hashlib
        try:
            unique_string = f"{fetch_Product_ID}-{Property_Address}-{Product_IMGs_list}-{fetch_Product_URL}"
            hashed_id = hashlib.sha256(unique_string.encode()).hexdigest()
            item['_id'] = hashed_id

            # Create a new MongoDB client for this thread
            client = pymongo.MongoClient(MONGO_URI)
            db = client[DB_NAME]
            collection_op = db[COLLECTION_OUTPUT]
            collection_ip = db[COLLECTION_INPUT]
        except:print("Something issue in your connection.......")

        #TODO:: Insert the item
        try:
            collection_op.insert_one(item)
            print("Item inserted successfully!")
        except Exception as e:
            print(f"Error: {e}")

        #TODO::updating portion
        try:
            collection_ip.update_one({"url": fetch_Product_URL}, {"$set": {"status": "Done"}})
            print("input status update sucessfully")
        except Exception as e:
            print(e)

        client.close()

def main():
    client = pymongo.MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection_ip = db[COLLECTION_INPUT]
    pending_tasks = list(collection_ip.find({"status": "Pending"}))

    if not pending_tasks:
        print("No pending tasks found.")
        return

    with ThreadPoolExecutor(max_workers=MAX_THREADS) as executor:
        futures = []
        for task in pending_tasks:
            url = task.get("url", "")
            future = executor.submit(process_task, url)
            futures.append(future)

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Error processing task: {e}")

    print("All tasks completed.")

if __name__ == "__main__":
    main()