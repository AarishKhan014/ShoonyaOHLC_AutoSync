from NorenApi import NorenApi
from playwright.sync_api import sync_playwright
from threading import Timer
import pandas as pd
import time
from datetime import datetime, date
import concurrent.futures
import pyotp
import requests
from tqdm import tqdm
import sys
import zipfile
import urllib.parse
import os
import io
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload
from google.oauth2 import service_account


# Force unbuffered output
sys.stdout.reconfigure(line_buffering=True)
# Ya phir purana tarika (Python 3.7+)
os.environ['PYTHONUNBUFFERED'] = '1'

current_ip = requests.get("https://api.ipify.org").text

USER = os.getenv("SHOONYA_USER")
PWD = os.getenv("SHOONYA_PWD")
QR_SECRET_OTP = os.getenv("SHOONYA_QR") #QR CODE
SECRET_CODE = os.getenv("SHOONYA_APP_KEY") #API/APP KEY

LOGIN_URL = f"https://trade.shoonya.com/OAuthlogin/investor-entry-level/login?api_key={USER}_U&route_to={USER}"
LOGIN_LINK_FOR_IP_UPDATE = "https://trade.shoonya.com/#/"

if not all([USER, PWD, QR_SECRET_OTP]):
    raise ValueError("Missing secrets! Please set SHOONYA_USER, SHOONYA_PASSWORD, SHOONYA_TOTP_SECRET in GitHub Secrets.")

current_ip = requests.get("https://api.ipify.org").text.strip()
print(f"Current Public IP: {current_ip}")
sys.stdout.flush()
print("Updating IP on Shoonya Account...")
sys.stdout.flush()

def ip_updater(max_retries=1):
    current_ip = requests.get("https://api.ipify.org").text.strip()
    print(f"Current Public IP: {current_ip}")
    sys.stdout.flush()

    for attempt in range(1, max_retries + 1):
        print(f"IP update attempt {attempt}/{max_retries}...")
        sys.stdout.flush()
        try:
            with sync_playwright() as p:
                # Use headless=False as requested by user
                browser = p.chromium.launch(headless=False)
                # Important: Create context and grant clipboard permissions
                context = browser.new_context(
                    permissions=["clipboard-read", "clipboard-write"]
                )
                
                # Extra safe: Grant permission specifically for Shoonya domain
                context.grant_permissions(
                    ["clipboard-read", "clipboard-write"],
                    origin=LOGIN_LINK_FOR_IP_UPDATE
                )

                page = context.new_page()
                page.on("console", lambda msg: print(f"BROWSER_CONSOLE: {msg.text}"))

                def dismiss_popups():
                    loop_count = 0
                    while loop_count < 5:
                        clicked_any = False
                        
                        # 1. Dismiss iframe popups
                        for frame in page.frames:
                            url_lower = frame.url.lower()
                            if any(keyword in url_lower for keyword in ["risk", "noren", "disclosure", "popup", "dialog"]):
                                print(f"Iframe popup detected. Closing...")
                                clicked = frame.evaluate("""() => {
                                    const selectors = ['button', 'a', 'input[type="button"]', 'input[type="submit"]'];
                                    for (const sel of selectors) {
                                        const elements = Array.from(document.querySelectorAll(sel));
                                        for (const el of elements) {
                                            const txt = (el.innerText || el.value || '').trim();
                                            if (/^(accept|agree|proceed|submit|ok|close|cancel|skip|later|remind)$/i.test(txt)) {
                                                el.click();
                                                return `Clicked button/input: "${txt}"`;
                                            }
                                        }
                                    }
                                    const divsAndSpans = Array.from(document.querySelectorAll('div, span'));
                                    for (const el of divsAndSpans) {
                                        const txt = (el.innerText || el.value || '').trim();
                                        if (/^(accept|agree|proceed|submit|ok|close|cancel|skip|later|remind)$/i.test(txt)) {
                                            el.click();
                                            return `Clicked div/span: "${txt}"`;
                                        }
                                    }
                                    for (const sel of selectors) {
                                        const elements = Array.from(document.querySelectorAll(sel));
                                        for (const el of elements) {
                                            const txt = (el.innerText || el.value || '').trim();
                                            if (/accept|agree|proceed|submit|ok|close|cancel|skip|later|remind/i.test(txt)) {
                                                el.click();
                                                return `Clicked fallback button/input: "${txt}"`;
                                            }
                                        }
                                    }
                                    return null;
                                }""")
                                if clicked:
                                    print(f"Action in iframe: {clicked}")
                                    page.wait_for_timeout(3000)
                                    clicked_any = True

                        # 2. Dismiss semantics popups in Flutter main view
                        clicked_semantics = page.evaluate(r"""() => {
                            const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                            if (!shadow) return false;
                            const elements = Array.from(shadow.querySelectorAll('flt-semantics'));
                            console.log("DEBUG POPUPS - Found elements: " + elements.length);
                            for (const el of elements) {
                                const label = el.getAttribute('aria-label') || '';
                                const role = el.getAttribute('role') || '';
                                if (label) {
                                    console.log("DEBUG POPUPS - Label: '" + label.replace(/\n/g, ' ') + "' | Role: '" + role + "'");
                                }
                            }
                            // 1. Try Close/Cancel/Skip/Later buttons first (role="button")
                            for (const btn of elements) {
                                const label = btn.getAttribute('aria-label') || '';
                                const role = btn.getAttribute('role') || '';
                                if (role === 'button' && /cancel|close|skip|later|remind/i.test(label)) {
                                    console.log("DEBUG POPUPS - Clicking cancel/close button: '" + label.replace(/\n/g, ' ') + "'");
                                    btn.click();
                                    return true;
                                }
                            }
                            // 2. Try OK/Accept/Proceed/Submit buttons (role="button")
                            for (const btn of elements) {
                                const label = btn.getAttribute('aria-label') || '';
                                const role = btn.getAttribute('role') || '';
                                if (role === 'button' && /accept|agree|proceed|submit|ok/i.test(label)) {
                                    console.log("DEBUG POPUPS - Clicking proceed/ok button: '" + label.replace(/\n/g, ' ') + "'");
                                    btn.click();
                                    return true;
                                }
                            }
                            // 3. Fallback to any element matching close/cancel keywords (but not checkbox)
                            for (const btn of elements) {
                                const label = btn.getAttribute('aria-label') || '';
                                const role = btn.getAttribute('role') || '';
                                if (role !== 'checkbox' && /cancel|close|skip|later|remind|don't ask|dont ask/i.test(label)) {
                                    console.log("DEBUG POPUPS - Clicking fallback close element: '" + label.replace(/\n/g, ' ') + "'");
                                    btn.click();
                                    return true;
                                }
                            }
                            // 4. Fallback to any element matching proceed/ok keywords (but not checkbox)
                            for (const btn of elements) {
                                const label = btn.getAttribute('aria-label') || '';
                                const role = btn.getAttribute('role') || '';
                                if (role !== 'checkbox' && /accept|agree|proceed|submit|ok/i.test(label)) {
                                    console.log("DEBUG POPUPS - Clicking fallback proceed element: '" + label.replace(/\n/g, ' ') + "'");
                                    btn.click();
                                    return true;
                                }
                            }
                            return false;
                        }""")
                        
                        if clicked_semantics:
                            page.wait_for_timeout(3000)
                            clicked_any = True
                            
                        if not clicked_any:
                            break
                        loop_count += 1

                print("Navigating to login page...")
                page.goto(LOGIN_LINK_FOR_IP_UPDATE)
                page.wait_for_timeout(20000)

                # Login form
                print("Entering credentials...")
                page.keyboard.type(USER)
                page.keyboard.press("Tab")
                page.keyboard.type(PWD)
                page.keyboard.press("Tab")

                totp = pyotp.TOTP(QR_SECRET_OTP).now()
                print(f"Generated TOTP: {totp}")
                page.keyboard.type(totp)
                page.keyboard.press("Tab")
                page.keyboard.press("Enter")

                page.wait_for_timeout(15000)  # Increased wait for login
                # Enable Flutter Web Accessibility
                print("Enabling accessibility mode...")
                page.evaluate("""() => {
                    const glassPane = document.querySelector('flt-glass-pane');
                    if (glassPane && glassPane.shadowRoot) {
                        const btn = glassPane.shadowRoot.querySelector('flt-semantics-placeholder[aria-label="Enable accessibility"]');
                        if (btn) btn.click();
                    }
                }""")
                page.wait_for_timeout(3000)

                # STEP 3: Handle dynamic popups (Risk Disclosure iframe or canvas modals) before waiting for profile button
                print("Checking for popups...")
                page.wait_for_timeout(10000)  # Wait for popups/dashboard to load
                dismiss_popups()

                # Wait for dashboard to load (wait for profile menu button matching user ID to appear)
                print("Waiting for dashboard to load (profile button)...")
                try:
                    page.wait_for_function(f"""() => {{
                        const pane = document.querySelector('flt-glass-pane');
                        if (pane && pane.shadowRoot) {{
                            return Array.from(pane.shadowRoot.querySelectorAll('flt-semantics'))
                                .some(el => {{
                                    const label = el.getAttribute('aria-label') || '';
                                    return label.includes('{USER}') || /profile/i.test(label);
                                }});
                        }}
                        return false;
                    }}""", timeout=25000)
                except Exception:
                    # Check if there is an error message (like wrong password or wrong OTP)
                    err_msg = page.evaluate("""() => {
                        const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                        const el = Array.from(shadow.querySelectorAll('flt-semantics'))
                            .find(e => /blocked|invalid|wrong/i.test(e.getAttribute('aria-label') || ''));
                        return el ? el.getAttribute('aria-label') : null;
                    }""")
                    if err_msg:
                        raise Exception(f"Login failed: {err_msg}")
                    raise Exception("Dashboard profile button did not appear (timeout)")

                # STEP 4: Navigate to Profile Settings (Click FA77222)
                print("Opening Profile menu (FA77222)...")
                profile_coords = page.evaluate(fr"""() => {{
                    const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                    const elements = Array.from(shadow.querySelectorAll('flt-semantics'));
                    console.log("DEBUG PROFILE SELECTOR - Found elements count: " + elements.length);
                    for (const el of elements) {{
                        const label = el.getAttribute('aria-label') || '';
                        if (label.includes('{USER}')) {{
                            console.log("DEBUG PROFILE SELECTOR - Matched USER: '" + label + "' | Length: " + label.length + " | Includes Nifty: " + label.includes('Nifty'));
                        }}
                    }}
                    const btn = elements.find(el => {{
                        const label = el.getAttribute('aria-label') || '';
                        return label.includes('{USER}') && !label.includes('Nifty') && label.length < 50;
                    }});
                    if (btn) {{
                        const rect = btn.getBoundingClientRect();
                        return {{
                            x: rect.left + rect.width / 2,
                            y: rect.top + rect.height / 2
                        }};
                    }}
                    return null;
                }}""")
                
                if not profile_coords:
                    raise Exception("Profile menu button FA77222 not found on dashboard")
                
                print(f"Profile button coordinates: {profile_coords}")
                page.mouse.click(profile_coords['x'], profile_coords['y'])
                page.wait_for_timeout(2000)

                # Dismiss any secondary popup (like Proceed/Cancel) that appears after opening the profile menu
                print("Checking for popups after opening profile menu...")
                dismiss_popups()

                # STEP 5: Click API KEY button
                print("Clicking API KEY...")
                api_key_coords = page.evaluate(r"""() => {
                    const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                    const btn = Array.from(shadow.querySelectorAll('flt-semantics'))
                        .find(el => {
                            const label = (el.getAttribute('aria-label') || '').toLowerCase();
                            return label.includes('api') && label.includes('key') && label.length < 30;
                        });
                    if (btn) {
                        const rect = btn.getBoundingClientRect();
                        return {
                            x: rect.left + rect.width / 2,
                            y: rect.top + rect.height / 2
                        };
                    }
                    return null;
                }""")
                
                if not api_key_coords:
                    raise Exception("API KEY button not found in semantics tree")
                
                print(f"API KEY button coordinates: {api_key_coords}")
                page.mouse.click(api_key_coords['x'], api_key_coords['y'])
                page.wait_for_timeout(3000)

                # STEP 6: Read and Update IP Address
                print("Finding Primary IP input field...")
                ip_field_coords = page.evaluate("""() => {
                    const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                    if (!shadow) return null;
                    const inputs = Array.from(shadow.querySelectorAll('input'));
                    inputs.forEach((el, index) => {
                        console.log(`DEBUG INPUTS - Input ${index} | Label: "${el.getAttribute('aria-label')}" | Value: "${el.value}"`);
                    });
                    const input = inputs.find(el => {
                        const label = (el.getAttribute('aria-label') || '').toLowerCase();
                        return label.includes('primary') && label.includes('ip');
                    }) || inputs.find(el => {
                        const label = (el.getAttribute('aria-label') || '').toLowerCase();
                        return label.includes('primary');
                    });
                    if (input) {
                        const rect = input.getBoundingClientRect();
                        return {
                            x: rect.left + rect.width / 2,
                            y: rect.top + rect.height / 2,
                            old_ip: input.value
                        };
                    }
                    return null;
                }""")
                
                if not ip_field_coords:
                    raise Exception("Primary IP input field not found on API settings page")
                
                print(f"Primary IP input field coordinates: {ip_field_coords}")
                page.mouse.click(ip_field_coords['x'], ip_field_coords['y'])
                page.wait_for_timeout(1000)
                
                old_ip = ip_field_coords.get("old_ip", "")
                print(f"Old Whitelisted IP: '{old_ip}'")
                
                if old_ip.strip() == current_ip:
                    print("✅ IP is already whitelisted and matches current public IP. No update needed!")
                    browser.close()
                    return True

                print(f"Updating IP to: {current_ip}")
                page.keyboard.press("Control+A")
                page.wait_for_timeout(500)
                page.keyboard.press("Backspace")
                page.keyboard.type(current_ip)
                page.wait_for_timeout(1000)

                # STEP 7: Click Update button
                print("Clicking Update button...")
                update_coords = page.evaluate(r"""() => {
                    const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                    const btn = Array.from(shadow.querySelectorAll('flt-semantics[role="button"]'))
                        .find(el => {
                            const label = (el.getAttribute('aria-label') || '').toLowerCase();
                            return label.includes('update') && label.length < 20;
                        });
                    if (btn) {
                        const rect = btn.getBoundingClientRect();
                        return {
                            x: rect.left + rect.width / 2,
                            y: rect.top + rect.height / 2
                        };
                    }
                    return null;
                }""")
                
                if not update_coords:
                    raise Exception("Update button not found on API settings page")
                
                print(f"Update button coordinates: {update_coords}")
                page.mouse.click(update_coords['x'], update_coords['y'])
                page.wait_for_timeout(3000)

                # STEP 8: Click Yes on Confirmation Dialog
                print("Clicking YES on confirmation dialog...")
                confirm_coords = page.evaluate(r"""() => {
                    const shadow = document.querySelector('flt-glass-pane').shadowRoot;
                    const btn = Array.from(shadow.querySelectorAll('flt-semantics[role="button"]'))
                        .find(el => {
                            const label = (el.getAttribute('aria-label') || '').toLowerCase();
                            return (label.includes('yes') || label.includes('continue') || label.includes('confirm') || label.includes('ok')) && label.length < 30;
                        });
                    if (btn) {
                        const rect = btn.getBoundingClientRect();
                        return {
                            x: rect.left + rect.width / 2,
                            y: rect.top + rect.height / 2
                        };
                    }
                    return null;
                }""")

                if not confirm_coords:
                    raise Exception("YES button not found on confirmation dialog")

                print(f"YES button coordinates: {confirm_coords}")
                page.mouse.click(confirm_coords['x'], confirm_coords['y'])
                page.wait_for_timeout(5000)
                print("✅ IP Whitelist updated successfully!")
                browser.close()
                return True
                
        except Exception as e:
            error_str = str(e)
            print(f"❌ Attempt {attempt} failed: {error_str}")
            sys.stdout.flush()
            
            # Immediately exit if it is a block or credentials/login error
            if any(msg in error_str for msg in ["Blocked", "Wrong Password", "Invalid", "failed: Login"]):
                print("Critical login/auth error detected. Stopping immediately to prevent account lock.")
                sys.stdout.flush()
                raise e
                
            if attempt == max_retries:
                raise Exception("Max retries exceeded. IP Whitelisting failed.")
            import time
            print("Holding browser open for 10 seconds for user inspection...")
            sys.stdout.flush()
            time.sleep(10)


ip_updater(max_retries=5)


print ("Now Generating Authentication Code.!")
sys.stdout.flush()

time.sleep(2)

def get_auth_code():
    # Generate current OTP dynamically
    totp = pyotp.TOTP(QR_SECRET_OTP).now()

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)  # headless=False so you can watch the browser
        page = browser.new_page()
        page.goto(LOGIN_URL)

        # Fill login form
        page.fill('#lgnusrid', USER)
        page.fill('#lgnpwd', PWD)
        page.fill('#lgnotp', totp)

        # Click login button
        page.click('.lgnBtnClss')

        # Wait for redirect to URL containing "auth_code"
        page.wait_for_url("**code**", timeout=15000)  # 15 seconds max

        # Get the final URL
        final_url = page.url

        # Parse the URL and extract the "code" parameter
        parsed = urllib.parse.urlparse(final_url)
        query_params = urllib.parse.parse_qs(parsed.query)
        auth_code = query_params.get('code', [None])[0]

        browser.close()
        return auth_code

# if __name__ == "__main__":
code = get_auth_code()
print("✅ Authentication code Generated:", code)
sys.stdout.flush()



cred = {
    'client_id': f'{USER}_U',
    'Secret_Code': SECRET_CODE,
    'UID': USER,
    'oauth_url': f'https://api.shoonya.com/NorenWClient/authenticate/{USER}_U'
}



class NorenApiPy(NorenApi):
    def __init__(self):
        super().__init__(host='https://api.shoonya.com/NorenWClientAPI/', websocket='wss://api.shoonya.com/NorenWS/')

api = NorenApiPy()


ret = api.getAccessToken(code, cred['Secret_Code'], cred['client_id'], cred['UID'])
print (ret)
if ret is not None:
    acc_tok, usrid, ref_tok, actid = ret
    print(f"""\nAccess token is : {acc_tok} \nRefresh token is : {ref_tok} \nUser ID token is : {usrid} \nAccount ID is : {actid} \n""")
    # Update values
    cred['Access_token'] = acc_tok
    cred['Account_ID'] = actid
    print (acc_tok, actid)
else:
    print("Failed to retrieve access token.")

# print(cred)
injected_headers = api.injectOAuthHeader(cred['Access_token'],cred['UID'],cred['Account_ID'])

print("✅ Successfully logged in to Shoonya API")


def get_time (time_string):
    data = time.strptime(time_string, "%Y-%m-%d %H:%M:%S")
    return int(time.mktime(data))


# Suppress debug logs
import logging
logging.getLogger("NorenRestApiPy").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)


#Modify Dates
start_time = datetime.strftime((datetime.strptime(str(date.today()), "%Y-%m-%d")), "%Y%m%d")
end_time = datetime.strftime((datetime.strptime(str(date.today()), "%Y-%m-%d")), "%Y%m%d")

# start_time = 20260427
# end_time = 20260427

st = get_time(f'{str(start_time)[:4]}-{str(start_time)[4:6]}-{str(start_time)[6:]} 01:00:00')
et = get_time(f'{str(end_time)[:4]}-{str(end_time)[4:6]}-{str(end_time)[6:]} 23:59:00')


#Extracting Spot
ret = api.get_time_price_series(exchange='NSE', token='26000', starttime=st, endtime=et, interval=1)
tokens = [{
    'NSE_SPOT':'26000'
}]
spot_df = pd.DataFrame.from_dict(ret)
spot_df.sort_values(by='time', inplace=True)
spot_df.reset_index(drop=True, inplace=True)
spot_df.rename(columns={
    'time': 'Datetime', 
    'into':'Open', 
    'inth':'High', 
    'intl':'Low', 
    'intc':'Close', 
    'v':'Volume', 
    'oi':'OI'}, inplace=True)
spot_df['Ticker'] = 'SPOT'
spot_df['Date'] = spot_df['Datetime'].apply (lambda x: x.split(' ')[0])
spot_df['Time'] = spot_df['Datetime'].apply (lambda x: x.split(' ')[-1])
spot_df['Days'] = spot_df['Date'].apply (lambda x: datetime.strptime(x, "%d-%m-%Y").strftime('%A'))
spot_df['Name'] = 'NIFTY'
spot_df['Type'] = 'INDEX'
spot_df['Strike_Price'] = None
spot_df['Expiry_Date'] = None
spot_df = spot_df[['Ticker', 'Date', 'Time', 'Days', 'Name', 'Datetime', 'Type', 'Strike_Price', 'Expiry_Date', 'Open', 'High', 'Low', 'Close', 'OI', 'Volume']]

print ('------------------')
print ('------------------')
print ('------------------')
print ('------------------')

print (f"***********Working For Date {str(start_time)[6:]}-{str(start_time)[4:6]}-{str(start_time)[:4]}***********")
print (f'✅Spot Downloaded..!!')
print (f'Size = {len(spot_df)}Rows')
print ('------------------')


# #Downloading Master Symbols
file = pd.read_csv("https://api.shoonya.com/NFO_symbols.txt.zip", compression='zip', engine='python', delimiter=',')
file = file[file['Symbol'] == 'NIFTY']
file['Expiry'] = file['Expiry'].apply (lambda x: datetime.strptime(x, "%d-%b-%Y"))

#Extracting Options Downloadable Dataframe
fut_df = file[file['Instrument'] == 'FUTIDX']
fut_df.sort_values(by='Expiry', inplace=True)
fut_df["Ticker"] = [f"NIFTY-{i*'I'}" for i in range(1, len(fut_df)+1)]
current_month = fut_df['Expiry'].min()
mid = (((spot_df['High'].astype(float).max() + spot_df['Low'].astype(float).min()) / 2) // 50) * 50
maxx = mid+(50*40)
minn = mid-(50*40)

opt_df = file[((file['Expiry'] <= current_month) | (file['Expiry'].isin(fut_df[fut_df['Expiry'] != fut_df['Expiry'].min()]['Expiry']))) & (file['Expiry'] >= (datetime.strptime(str(date.today()), "%Y-%m-%d"))) & (file['StrikePrice'] >= minn) & (file['StrikePrice'] <= maxx)]
opt_df.reset_index(drop=True, inplace=True) 


#Downloading OPTIONS Data
options_df = pd.DataFrame()

progress_bar = tqdm(total=len(opt_df), desc="Downloading Options Data", dynamic_ncols=True, position=0, leave=True)
for idx, rows in opt_df.iterrows():
    sys.stdout.write(f"\rProcessing Index: {idx}/{len(opt_df)} | Token: {rows['Token']} | Symbol: {rows['TradingSymbol']}  ")
    sys.stdout.flush()
    
    ret = api.get_time_price_series(exchange=rows['Exchange'], token=str(rows['Token']), starttime=st, endtime=et, interval=1)
    
    if ret and len(ret) >= 375:
        tempdf = pd.DataFrame.from_dict(ret)

        tempdf['Ticker'] = rows['TradingSymbol']
        tempdf['Date'] = tempdf['time'].apply(lambda x: x.split(' ')[0])
        tempdf['Time'] = tempdf['time'].apply(lambda x: x.split(' ')[-1])
        tempdf['Days'] = tempdf['Date'].apply(lambda x: datetime.strptime(x, "%d-%m-%Y").strftime('%A'))
        tempdf['Name'] = 'NIFTY'
        tempdf.rename(columns={'time': 'Datetime'}, inplace=True)

        if tempdf['Ticker'].iloc[0][-6:-5] == 'P':
            tempdf['Type'] = 'PE'
            tempdf['Strike_Price'] = tempdf['Ticker'].iloc[0][-5:]
            tempdf['Expiry_Date'] = rows['Expiry']

        elif tempdf['Ticker'].iloc[0][-6:-5] == 'C':
            tempdf['Type'] = 'CE'
            tempdf['Strike_Price'] = tempdf['Ticker'].iloc[0][-5:]
            tempdf['Expiry_Date'] = rows['Expiry']

        tempdf.rename(columns={'into': 'Open', 'inth': 'High', 'intl': 'Low', 'intc': 'Close', 'oi': 'OI', 'v': 'Volume'}, inplace=True)
        tempdf = tempdf[['Ticker', 'Date', 'Time', 'Days', 'Name', 'Datetime', 'Type', 'Strike_Price', 'Expiry_Date', 'Open', 'High', 'Low', 'Close', 'OI', 'Volume']]
        tempdf['Time'] = tempdf['Time'].apply(lambda x: datetime.strptime(x, "%H:%M:%S").time())

        tempdf.sort_values(by='Time', inplace=True)
        options_df = pd.concat([options_df, tempdf])

    progress_bar.update(1)

progress_bar.close()
print("\n✅ Options Data Downloaded..!!")
print ('------------------')


#Downloading Futures Data
futures_df = pd.DataFrame()

for idx, rows in fut_df.iterrows():
    ret = api.get_time_price_series(exchange=rows['Exchange'], token=str(rows['Token']), starttime=st, endtime=et, interval=1)
    tempdf = pd.DataFrame.from_dict(ret)

    if ret and len(ret) >= 375:
        tempdf = pd.DataFrame.from_dict(ret)

        tempdf['Ticker'] = rows['Ticker']
        tempdf['Date'] = tempdf['time'].apply (lambda x: x.split(' ')[0])
        tempdf['Time'] = tempdf['time'].apply (lambda x: x.split(' ')[-1])
        tempdf['Days'] = tempdf['Date'].apply (lambda x: datetime.strptime(x, "%d-%m-%Y").strftime('%A'))
        tempdf['Name'] = 'NIFTY'
        tempdf.rename(columns={'time' : 'Datetime'}, inplace=True)

        tempdf['Type'] = 'FUT'
        tempdf['Strike_Price'] = None
        tempdf['Expiry_Date'] = rows['Expiry']

        tempdf.rename(columns={'into':'Open', 'inth':'High', 'intl':'Low', 'intc':'Close', 'oi':'OI', 'v':'Volume'}, inplace=True)
        tempdf = tempdf[['Ticker', 'Date', 'Time', 'Days', 'Name','Datetime', 'Type', 'Strike_Price', 'Expiry_Date', 'Open', 'High', 'Low', 'Close', 'OI', 'Volume']]
        tempdf['Time'] = tempdf['Time'].apply (lambda x: datetime.strptime(x, "%H:%M:%S").time())

        tempdf.sort_values(by='Time', inplace=True)

        futures_df = pd.concat([futures_df, tempdf])

print ('✅Futures Data Downloaded..!!')
print ('------------------')

if (len(spot_df) > 0) & (len(options_df) > 0) & (len(futures_df) > 0):
    print ('All Data Seems Correctly Downloaded.')
else:
    print ('Check Data Manually (Error Found)..!')

final_df = pd.concat([spot_df, options_df, futures_df])

final_df['Time'] = final_df['Time'].astype(str)
final_df['Datetime'] = final_df['Datetime'].astype(str)
final_df["Time"] = (final_df["Time"].str.slice(0, 6) + "59").astype(str)
final_df["Datetime"] = (final_df["Datetime"].str.slice(0, 17) + "59").astype(str)


file_name = f"NIFTY_{datetime.strftime(datetime.strptime(str(start_time), '%Y%m%d'), '%d%m%Y')}"


# 🔹 Load Google Service Account Credentials
SERVICE_ACCOUNT_FILE = "service_account.json"  # Path to your JSON key file
SCOPES = ["https://www.googleapis.com/auth/drive.file"]

creds = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=SCOPES)
service = build("drive", "v3", credentials=creds)

# 🔹 Your Google Drive Folder ID
FOLDER_ID = os.getenv("GDRIVE_FOLDER_ID")  # Replace with your actual Folder ID

def upload_dataframe_to_drive(df, file_name):
    """Uploads a Pandas DataFrame as a CSV directly to Google Drive without saving locally"""
    
    # Convert DataFrame to CSV in memory (no local file)
    csv_buffer = io.BytesIO()
    df.to_csv(csv_buffer, index=False)
    csv_buffer.seek(0)

    # Metadata for Google Drive file
    file_metadata = {
        "name": file_name,  # Name in Google Drive
        "parents": [FOLDER_ID],  # Upload inside specific Google Drive folder
        "mimeType": "text/csv"
    }

    # Upload CSV file from memory
    media = MediaIoBaseUpload(csv_buffer, mimetype="text/csv", resumable=True)
    file = service.files().create(body=file_metadata, media_body=media, fields="id").execute()

    print(f"✅ File uploaded to Google Drive: {file_name}")

upload_dataframe_to_drive(final_df, f"{file_name}.csv")

print ('------------------')
print ('✅Final Data Merged And Stored In Specified Locations..!')
